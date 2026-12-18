//! ID aliases: a bounded map from track IDs and folder IDs that a folder rename replaced to
//! the IDs that replaced them. It lives outside the library index, so a rescan keeps it, and
//! it lets the audio element keep streaming from the URL it started with.

use std::collections::{HashMap, HashSet, VecDeque};

use crate::events::IdChange;

pub(super) const MAX_ID_ALIASES: usize = 4_096;

#[derive(Debug)]
pub(super) struct IdAliases {
    current_by_old: HashMap<String, String>,
    /// Old IDs, oldest first.
    order: VecDeque<String>,
    capacity: usize,
}

impl Default for IdAliases {
    fn default() -> Self {
        Self::with_capacity(MAX_ID_ALIASES)
    }
}

impl IdAliases {
    pub(super) fn with_capacity(capacity: usize) -> Self {
        Self {
            current_by_old: HashMap::new(),
            order: VecDeque::new(),
            capacity,
        }
    }

    /// The current ID that `old_id` was renamed to, if it was.
    pub(super) fn resolve(&self, old_id: &str) -> Option<&str> {
        self.current_by_old.get(old_id).map(String::as_str)
    }

    /// Record one rename's ID changes. Every older alias that pointed at a replaced ID now
    /// points at its replacement, so each old ID resolves in one step. An ID that is current
    /// again stops being an alias. The oldest aliases go first once the map is full.
    pub(super) fn record(&mut self, changes: &[IdChange]) {
        let new_by_old: HashMap<&str, &str> = changes
            .iter()
            .filter(|c| c.old_id != c.new_id)
            .map(|c| (c.old_id.as_str(), c.new_id.as_str()))
            .collect();
        if new_by_old.is_empty() {
            return;
        }
        for current in self.current_by_old.values_mut() {
            if let Some(&new_id) = new_by_old.get(current.as_str()) {
                *current = new_id.to_string();
            }
        }

        let current_again: HashSet<&str> = new_by_old.values().copied().collect();
        let mut dropped: HashSet<String> = HashSet::new();
        self.current_by_old.retain(|old, current| {
            let keep = old != current && !current_again.contains(old.as_str());
            if !keep {
                dropped.insert(old.clone());
            }
            keep
        });
        for &old in new_by_old.keys() {
            if self.current_by_old.contains_key(old) {
                dropped.insert(old.to_string());
            }
        }
        if !dropped.is_empty() {
            self.order.retain(|old| !dropped.contains(old));
        }

        for change in changes.iter().filter(|c| c.old_id != c.new_id) {
            let current = new_by_old[change.old_id.as_str()];
            self.current_by_old
                .insert(change.old_id.clone(), current.to_string());
            self.order.push_back(change.old_id.clone());
        }
        while self.current_by_old.len() > self.capacity {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.current_by_old.remove(&oldest);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(old_id: &str, new_id: &str) -> IdChange {
        IdChange {
            old_id: old_id.to_string(),
            new_id: new_id.to_string(),
        }
    }

    #[test]
    fn aliases_chain_so_every_old_id_points_at_the_current_one() {
        let mut aliases = IdAliases::default();
        aliases.record(&[change("a", "b")]);
        aliases.record(&[change("b", "c")]);

        assert_eq!(aliases.resolve("a"), Some("c"));
        assert_eq!(aliases.resolve("b"), Some("c"));
        assert_eq!(aliases.resolve("c"), None);

        // Renaming back makes "a" current again, so it is no longer an alias.
        aliases.record(&[change("c", "a")]);
        assert_eq!(aliases.resolve("a"), None);
        assert_eq!(aliases.resolve("b"), Some("a"));
        assert_eq!(aliases.resolve("c"), Some("a"));
    }

    #[test]
    fn a_full_alias_map_drops_the_oldest_aliases_first() {
        let mut aliases = IdAliases::with_capacity(3);
        aliases.record(&[change("a1", "b1"), change("a2", "b2")]);
        aliases.record(&[change("a3", "b3"), change("a4", "b4")]);

        assert_eq!(aliases.resolve("a1"), None);
        assert_eq!(aliases.resolve("a2"), Some("b2"));
        assert_eq!(aliases.resolve("a3"), Some("b3"));
        assert_eq!(aliases.resolve("a4"), Some("b4"));
        assert_eq!(MAX_ID_ALIASES, 4_096);
        assert_eq!(IdAliases::default().capacity, MAX_ID_ALIASES);
    }
}
