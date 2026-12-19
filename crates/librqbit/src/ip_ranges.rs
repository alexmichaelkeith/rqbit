use anyhow::{Context, Result};
use async_compression::tokio::bufread::GzipDecoder;
use futures::TryStreamExt;
use std::iter::empty;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::ops::Range;
use std::path::Path;
use tokio::io::{AsyncBufRead, AsyncRead, AsyncReadExt};
use tokio::{io::AsyncBufReadExt, io::BufReader};
use tokio_util::io::StreamReader;
use tracing::trace;
use url::Url;

// Disjoint, inclusive bounds avoid overflow at the last IPv4 or IPv6
// address. Large overlapping provider lists are compacted once at load.
struct Ranges<T>(Vec<(T, T)>);

impl<T: Ord + Copy> Ranges<T> {
    fn from_unsorted(mut ranges: Vec<(T, T)>) -> Self {
        ranges.sort_unstable();
        ranges.dedup_by(|next, prev| {
            if next.0 <= prev.1 {
                prev.1 = prev.1.max(next.1);
                true
            } else {
                false
            }
        });
        ranges.shrink_to_fit();
        Self(ranges)
    }

    fn contains(&self, addr: T) -> bool {
        let n = self.0.partition_point(|&(start, _)| start <= addr);
        n > 0 && addr <= self.0[n - 1].1
    }
}

pub struct IpRanges {
    v4: Ranges<Ipv4Addr>,
    v6: Ranges<Ipv6Addr>,
    entries: usize,
}

impl Default for IpRanges {
    fn default() -> Self {
        Self::new(empty(), empty())
    }
}

impl IpRanges {
    /// Manual ranges retain their Rust half-open semantics. File formats
    /// specify inclusive endpoints and use from_inclusive directly.
    pub fn new(
        v4_ranges: impl IntoIterator<Item = Range<Ipv4Addr>>,
        v6_ranges: impl IntoIterator<Item = Range<Ipv6Addr>>,
    ) -> Self {
        Self::from_inclusive(
            v4_ranges
                .into_iter()
                .filter(|r| r.start < r.end)
                .map(|r| (r.start, Ipv4Addr::from_bits(r.end.to_bits() - 1)))
                .collect(),
            v6_ranges
                .into_iter()
                .filter(|r| r.start < r.end)
                .map(|r| (r.start, Ipv6Addr::from_bits(r.end.to_bits() - 1)))
                .collect(),
        )
    }

    fn from_inclusive(v4: Vec<(Ipv4Addr, Ipv4Addr)>, v6: Vec<(Ipv6Addr, Ipv6Addr)>) -> Self {
        Self {
            entries: v4.len() + v6.len(),
            v4: Ranges::from_unsorted(v4),
            v6: Ranges::from_unsorted(v6),
        }
    }

    pub fn len(&self) -> usize {
        self.entries
    }

    pub fn is_empty(&self) -> bool {
        self.entries == 0
    }

    pub async fn load_from_url(client: &reqwest::Client, url: &str) -> Result<Self> {
        let parsed_url = Url::parse(url).context("failed to parse URL")?;

        if parsed_url.scheme() == "file" {
            let path = parsed_url
                .to_file_path()
                .ok()
                .context("failed to convert file URL to path")?;
            return Self::load_from_file(path).await;
        }

        let response = client
            .get(parsed_url)
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .context("error fetching list")?;
        if !response.status().is_success() {
            anyhow::bail!("error fetching list: HTTP {}", response.status());
        }

        let mut reader = StreamReader::new(response.bytes_stream().map_err(std::io::Error::other));
        let bl = Self::create_from_stream(&mut reader).await?;
        Ok(bl)
    }

    pub async fn load_from_file<P: AsRef<Path>>(path: P) -> Result<Self> {
        let mut file = tokio::fs::File::open(path).await?;
        Self::create_from_stream(&mut file).await
    }

    async fn create_from_stream(reader: &mut (dyn AsyncRead + Unpin + Send)) -> Result<Self> {
        // A network read can return just one byte, including in a gzip header.
        let mut magic = [0u8; 2];
        reader
            .read_exact(&mut magic)
            .await
            .context("incomplete address list")?;
        let mut input = BufReader::new(magic.as_slice().chain(reader));
        if magic == [0x1f, 0x8b] {
            trace!("detected gzip stream, decompressing");
            let mut decoder = GzipDecoder::new(input);
            decoder.multiple_members(true);
            Self::create_from_decoded_stream(&mut BufReader::new(decoder)).await
        } else {
            Self::create_from_decoded_stream(&mut input).await
        }
    }

    async fn create_from_decoded_stream(
        reader: &mut (dyn AsyncBufRead + Unpin + Send),
    ) -> Result<Self> {
        let mut v4 = Vec::new();
        let mut v6 = Vec::new();

        const MAX_LINE: u64 = 64 * 1024;
        let mut line = Vec::new();
        let mut rejected = 0usize;
        loop {
            line.clear();
            let bytes = (&mut *reader)
                .take(MAX_LINE + 1)
                .read_until(b'\n', &mut line)
                .await?;
            if bytes == 0 {
                break;
            }
            anyhow::ensure!(bytes as u64 <= MAX_LINE, "address list line too long");
            // Descriptions in some legacy files use single-byte encodings.
            let text = String::from_utf8_lossy(&line);
            let entry = text
                .trim_start_matches('\u{feff}')
                .split('#')
                .next()
                .unwrap_or_default()
                .trim();
            if entry.is_empty() || entry.starts_with("//") || entry.starts_with(';') {
                continue;
            }
            match parse_ip_range(entry) {
                Some(IpRange::V4(start, end)) => v4.push((start, end)),
                Some(IpRange::V6(start, end)) => v6.push((start, end)),
                None => rejected += 1,
            }
        }
        let result = Self::from_inclusive(v4, v6);
        if rejected > 0 {
            anyhow::ensure!(!result.is_empty(), "address list contains no valid entries");
            tracing::debug!(rejected, "ignored invalid address list entries");
        }
        Ok(result)
    }

    pub fn has(&self, ip: IpAddr) -> bool {
        match ip {
            IpAddr::V4(a) => self.v4.contains(a),
            IpAddr::V6(a) => {
                self.v6.contains(a) || a.to_ipv4_mapped().is_some_and(|v4| self.v4.contains(v4))
            }
        }
    }
}

enum IpRange {
    V4(Ipv4Addr, Ipv4Addr),
    V6(Ipv6Addr, Ipv6Addr),
}

fn parse_address(raw: &str) -> Option<IpAddr> {
    let raw = raw.trim();
    if let Ok(ip) = raw.parse() {
        return Some(ip);
    }
    // eMule ipfilter.dat commonly zero pads decimal octets.
    let mut parts = raw.split('.');
    let mut bytes = [0; 4];
    for byte in &mut bytes {
        let part = parts.next()?;
        if part.len() > 3 || !part.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        *byte = part.parse().ok()?;
    }
    parts
        .next()
        .is_none()
        .then_some(IpAddr::V4(Ipv4Addr::from(bytes)))
}

fn parse_ip_range(line: &str) -> Option<IpRange> {
    // PeerGuardian names may contain commas, colons or hyphens. Locate
    // the last range separator before the end address, then peel its label.
    fn parse_bounds(text: &str) -> Option<IpRange> {
        let (left, right) = text.rsplit_once('-')?;
        let end = parse_address(right)?;
        let start = parse_address(left).or_else(|| {
            let address = match end {
                IpAddr::V4(_) => left.rsplit_once(':')?.1,
                IpAddr::V6(_) => left.split_once(':')?.1,
            };
            parse_address(address)
        })?;
        match (start, end) {
            (IpAddr::V4(a), IpAddr::V4(b)) if a <= b => Some(IpRange::V4(a, b)),
            (IpAddr::V6(a), IpAddr::V6(b)) if a <= b => Some(IpRange::V6(a, b)),
            _ => None,
        }
    }
    if let Some(range) = parse_bounds(line) {
        return Some(range);
    }
    let entry = line.split(',').next()?.trim();
    if let Some(range) = parse_bounds(entry) {
        return Some(range);
    }
    let (addr, prefix) = match entry.split_once('/') {
        Some((addr, bits)) => (parse_address(addr)?, Some(bits.trim().parse::<u32>().ok()?)),
        None => (parse_address(entry)?, None),
    };
    match addr {
        IpAddr::V4(ip) => {
            let shift = 32u32.checked_sub(prefix.unwrap_or(32))?;
            let mask = u32::MAX.checked_shl(shift).unwrap_or(0);
            Some(IpRange::V4(
                Ipv4Addr::from_bits(ip.to_bits() & mask),
                Ipv4Addr::from_bits(ip.to_bits() | !mask),
            ))
        }
        IpAddr::V6(ip) => {
            let shift = 128u32.checked_sub(prefix.unwrap_or(128))?;
            let mask = u128::MAX.checked_shl(shift).unwrap_or(0);
            Some(IpRange::V6(
                Ipv6Addr::from_bits(ip.to_bits() & mask),
                Ipv6Addr::from_bits(ip.to_bits() | !mask),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use crate::tests::test_util::setup_test_logging;

    use super::*;
    use async_compression::tokio::write::GzipEncoder;
    use tokio::io::AsyncWriteExt;

    const LIST: &[u8] = br#"
    # test
    local:192.168.1.1-192.168.1.255
    localv6:2001:db8::1-2001:db8::ffff
    "#;

    #[tokio::test]
    async fn test_list_gzipped() -> Result<()> {
        let mut gzipped_list = Vec::new();
        {
            let mut encoder = GzipEncoder::new(&mut gzipped_list);
            encoder.write_all(LIST).await.unwrap();
            encoder.flush().await.unwrap();
            encoder.shutdown().await.unwrap();
        }
        let list = IpRanges::create_from_stream(&mut Cursor::new(gzipped_list)).await?;
        assert!(list.has("192.168.1.1".parse().unwrap()));
        assert!(!list.has("8.8.8.8".parse().unwrap()));

        Ok(())
    }

    #[tokio::test]
    async fn test_list_plaintext() -> Result<()> {
        let list = IpRanges::create_from_stream(&mut Cursor::new(LIST)).await?;
        assert!(list.has("192.168.1.1".parse().unwrap()));
        assert!(!list.has("8.8.8.8".parse().unwrap()));

        Ok(())
    }

    #[tokio::test]
    async fn test_list_from_plaintext_file() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("list.txt");
        let mut temp_file = tokio::fs::File::create(&path).await?;
        tokio::io::AsyncWriteExt::write_all(&mut temp_file, LIST).await?;
        // Tokio writes can complete in the background; wait before reopening.
        temp_file.flush().await?;
        drop(temp_file);

        // Load the list from the file
        let list = IpRanges::load_from_file(&path).await?;

        // Verify the list
        assert!(list.has("192.168.1.1".parse().unwrap()));
        assert!(!list.has("8.8.8.8".parse().unwrap()));
        assert!(list.has("2001:db8::1".parse().unwrap()));
        assert!(!list.has("2001:4860:4860::8888".parse().unwrap()));

        Ok(())
    }

    #[test]
    fn test_list_empty() {
        let list = IpRanges::default();
        assert!(!list.has("127.0.0.1".parse().unwrap()));
        assert!(!list.has("::1".parse().unwrap()));
    }

    #[test]
    fn test_manual_ranges() {
        // Add IPv4 range
        let start_v4: Ipv4Addr = "192.168.0.0".parse().unwrap();
        let end_v4: Ipv4Addr = "192.168.255.255".parse().unwrap();
        let ipv4_range = start_v4..end_v4;

        // Add IPv6 range
        let start_v6: Ipv6Addr = "2001:db8::".parse().unwrap();
        let end_v6: Ipv6Addr = "2001:db8::ffff".parse().unwrap();
        let ipv6_range = start_v6..end_v6;

        let list = IpRanges::new(Some(ipv4_range), Some(ipv6_range));
        // Test IPv4 addresses
        assert!(list.has("192.168.1.1".parse().unwrap()));
        assert!(!list.has("10.0.0.1".parse().unwrap()));

        // Test IPv6 addresses
        assert!(list.has("2001:db8::1".parse().unwrap()));
        assert!(!list.has("2001:db9::1".parse().unwrap()));
    }

    #[ignore]
    #[tokio::test]
    async fn test_list_real_url() {
        setup_test_logging();
        let client = reqwest::Client::new();
        let _ = IpRanges::load_from_url(&client, "https://raw.githubusercontent.com/Naunter/BT_BlockLists/refs/heads/master/bt_blocklists.gz")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn address_lists_accept_cidr_single_ips_and_legacy_descriptions() -> Result<()> {
        let input = b"\xef\xbb\xbf# compact list\r\n\
            127.0.0.1\n\
            10.20.30.122/24 # masked host\n\
            010.020.030.250 - 010.020.031.010 , 000 , test-legacy\xff\n\
            label, with-punctuation:group:10.20.31.8-10.20.31.20\n\
            2001:db8::5/126\n\
            2001:db8::9 - 2001:db8::c\n\
            name:2001:db8::a-2001:db8::e\n\
            255.255.255.254-255.255.255.255\n\
            ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff/128\n\
            invalid entry\n";
        let list = IpRanges::create_from_stream(&mut Cursor::new(input)).await?;
        assert_eq!(list.len(), 9);
        assert_eq!(list.v4.0.len(), 3);
        assert_eq!(list.v6.0.len(), 3);
        for addr in [
            "127.0.0.1",
            "::ffff:127.0.0.1",
            "10.20.30.0",
            "10.20.30.251",
            "10.20.31.20",
            "2001:db8::4",
            "2001:db8::7",
            "2001:db8::e",
            "255.255.255.255",
            "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
        ] {
            assert!(list.has(addr.parse()?), "{addr}");
        }
        for addr in [
            "127.0.0.2",
            "10.20.29.255",
            "10.20.31.21",
            "2001:db8::8",
            "2001:db8::f",
            "255.255.255.253",
        ] {
            assert!(!list.has(addr.parse()?), "{addr}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn address_lists_reject_bad_data_and_include_full_prefix_endpoints() -> Result<()> {
        for input in [
            "<html>Service unavailable</html>",
            "127.0.0.1/33",
            "127.0.0.8-127.0.0.1",
            "2001:db8::a/129",
            "127.0.0.1-::1",
        ] {
            assert!(
                IpRanges::create_from_stream(&mut Cursor::new(input.as_bytes()))
                    .await
                    .is_err(),
                "{input}"
            );
        }
        let list = IpRanges::create_from_stream(&mut Cursor::new(b"0.0.0.0/0\n::/0\n")).await?;
        for addr in [
            "0.0.0.0",
            "255.255.255.255",
            "::",
            "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
        ] {
            assert!(list.has(addr.parse()?));
        }
        let mut bytes = Vec::new();
        for block in [b"127.0.0.1\n".as_slice(), b"::1\n"] {
            let mut enc = GzipEncoder::new(Vec::new());
            enc.write_all(block).await?;
            enc.shutdown().await?;
            bytes.extend(enc.into_inner());
        }
        let mut fragmented = BufReader::with_capacity(1, Cursor::new(bytes));
        let list = IpRanges::create_from_stream(&mut fragmented).await?;
        assert_eq!(list.len(), 2);
        assert!(list.has("127.0.0.1".parse()?));
        assert!(list.has("::1".parse()?));
        Ok(())
    }
}
