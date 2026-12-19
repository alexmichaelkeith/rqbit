//! Inherited share limits are resolved locally. Never persist a resolved
//! policy as a per-torrent override, or configuration changes would be lost.
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use serde::{Deserialize, Serialize};

use crate::{ManagedTorrent, SeedLimitError, SeedLimits, Session};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TorrentLabels {
    pub category: Option<String>,
    pub tags: BTreeSet<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum SeedRuleError {
    #[error("Use nonempty categories and tags without control characters")]
    Label,
    #[error("Use an exact tracker hostname without a port, path or protocol")]
    Host,
    #[error("Each category or tracker may have only one rule")]
    Duplicate,
    #[error(transparent)]
    Limit(#[from] SeedLimitError),
}

fn label(value: &str) -> Result<String, SeedRuleError> {
    if value.trim().is_empty() || value.chars().any(char::is_control) {
        return Err(SeedRuleError::Label);
    }
    Ok(value.trim().to_owned())
}

impl TorrentLabels {
    pub(crate) fn normalized(self) -> Result<Self, SeedRuleError> {
        Ok(Self {
            category: self.category.as_deref().map(label).transpose()?,
            tags: self
                .tags
                .into_iter()
                .map(|s| label(&s))
                .collect::<Result<_, _>>()?,
        })
    }
}

/// An explicit torrent limit overrides a category, which overrides the first
/// matching host in configured tier order. Empty category or host limits
/// explicitly disable inherited limits for that match.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SeedRules {
    pub categories: BTreeMap<String, SeedLimits>,
    pub trackers: BTreeMap<String, SeedLimits>,
}

fn host(value: &str) -> Result<String, SeedRuleError> {
    let text = value.trim().trim_end_matches('.');
    if text.contains(['%', '@', '/', '?', '#']) || text.chars().any(char::is_control) {
        return Err(SeedRuleError::Host);
    }
    url::Host::parse(text)
        .map(|h| h.to_string())
        .map_err(|_| SeedRuleError::Host)
}

impl SeedRules {
    pub(crate) fn normalized(self) -> Result<Self, SeedRuleError> {
        let mut out = Self::default();
        for (name, limits) in self.categories {
            limits.validate()?;
            if out.categories.insert(label(&name)?, limits).is_some() {
                return Err(SeedRuleError::Duplicate);
            }
        }
        for (name, limits) in self.trackers {
            limits.validate()?;
            if out.trackers.insert(host(&name)?, limits).is_some() {
                return Err(SeedRuleError::Duplicate);
            }
        }
        Ok(out)
    }

    pub(crate) fn inherited(&self, torrent: &ManagedTorrent) -> SeedLimits {
        if let Some(category) = torrent.shared.labels.read().category.as_ref()
            && let Some(limits) = self.categories.get(category)
        {
            return *limits;
        }
        if !self.trackers.is_empty() {
            for url in torrent.tracker_tiers().iter().flatten() {
                if let Some(key) = url.host_str().and_then(|v| host(v).ok())
                    && let Some(limits) = self.trackers.get(&key)
                {
                    return *limits;
                }
            }
        }
        SeedLimits::default()
    }
}

impl ManagedTorrent {
    pub fn labels(&self) -> TorrentLabels {
        self.shared.labels.read().clone()
    }
}

impl Session {
    pub fn seed_rules(&self) -> SeedRules {
        self.seed_rules.read().clone()
    }

    /// Replace the session policy. Already paused torrents stay paused.
    pub fn set_seed_rules(&self, rules: SeedRules) -> Result<(), SeedRuleError> {
        *self.seed_rules.write() = rules.normalized()?;
        let torrents = self.with_torrents(|it| it.map(|(_, t)| t.clone()).collect::<Vec<_>>());
        for torrent in torrents {
            self.apply_seed_rules(&torrent);
        }
        Ok(())
    }

    pub async fn update_labels(
        &self,
        torrent: &Arc<ManagedTorrent>,
        labels: TorrentLabels,
    ) -> Result<(), SeedRuleError> {
        if !self
            .get(torrent.id().into())
            .is_some_and(|t| Arc::ptr_eq(&t, torrent))
        {
            return Err(SeedLimitError::Missing.into());
        }
        *torrent.shared.labels.write() = labels.normalized()?;
        self.apply_seed_rules(torrent);
        self.try_update_persistence_metadata(torrent).await;
        Ok(())
    }
}
