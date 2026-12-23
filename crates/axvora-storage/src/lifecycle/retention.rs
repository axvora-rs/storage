use jiff::{SignedDuration, Timestamp};

use crate::{ObjectMeta, ObjectStore};

use super::LifecycleError;
use super::deletion::{DeletionAudit, DeletionPolicy, DeletionReport, delete_objects};
use super::matches_prefix;

/// Age-based retention with a protected floor of newest objects.
#[derive(Clone, Debug)]
pub struct RetentionPolicy {
    /// Objects older than this are eligible for expiry.
    pub max_age: SignedDuration,
    /// The newest objects are always kept, regardless of age.
    pub retain_latest: usize,
    /// Keys under these prefixes are never expired.
    pub protected_prefixes: Vec<String>,
}

impl RetentionPolicy {
    pub fn new(max_age: SignedDuration, retain_latest: usize) -> Self {
        Self {
            max_age,
            retain_latest,
            protected_prefixes: Vec::new(),
        }
    }

    pub fn protect(mut self, prefix: impl Into<String>) -> Self {
        self.protected_prefixes.push(prefix.into());
        self
    }

    pub fn protects(&self, key: &str) -> bool {
        matches_prefix(key, &self.protected_prefixes)
    }
}

/// The outcome of evaluating a policy against a listing, before any deletion.
#[derive(Clone, Debug, Default)]
pub struct RetentionPlan {
    pub expire: Vec<ObjectMeta>,
    pub retained: usize,
    /// Objects kept because their modification time is unknown.
    pub unknown_age: usize,
}

impl RetentionPlan {
    /// Orders objects newest first and marks those older than the cutoff for
    /// expiry. Objects without a modification time are retained: an unknown
    /// age must never cause data loss.
    pub fn build(objects: &[ObjectMeta], policy: &RetentionPolicy, now: Timestamp) -> Self {
        // A failed subtraction (huge max_age) keeps everything, failing closed.
        let cutoff = now.checked_sub(policy.max_age).ok();
        let mut order: Vec<usize> = (0..objects.len()).collect();
        order.sort_by(
            |&left, &right| match (objects[left].modified, objects[right].modified) {
                (Some(left), Some(right)) => right.cmp(&left),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            },
        );
        let mut newest = vec![false; objects.len()];
        for &index in order.iter().take(policy.retain_latest) {
            newest[index] = true;
        }
        let mut plan = Self::default();
        for (index, object) in objects.iter().enumerate() {
            let Some(modified) = object.modified else {
                plan.unknown_age += 1;
                plan.retained += 1;
                continue;
            };
            let expired = cutoff.is_some_and(|cutoff| modified < cutoff);
            if expired && !newest[index] && !policy.protects(&object.key) {
                plan.expire.push(object.clone());
            } else {
                plan.retained += 1;
            }
        }
        plan.expire.sort_by(|left, right| left.key.cmp(&right.key));
        plan
    }

    pub fn expire_bytes(&self) -> u64 {
        self.expire
            .iter()
            .fold(0u64, |total, object| total.saturating_add(object.size))
    }
}

/// Result of enforcing retention: what was retained and what the deletion did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RetentionReport {
    pub retained: usize,
    pub unknown_age: usize,
    pub deletion: DeletionReport,
}

/// Lists `prefix`, plans expiry and deletes the expired objects within the
/// deletion bounds. Bounds are checked before the first deletion.
pub async fn enforce_retention<S: ObjectStore>(
    store: &S,
    prefix: Option<&str>,
    policy: &RetentionPolicy,
    now: Timestamp,
    limits: &DeletionPolicy,
    dry_run: bool,
    audit: &dyn DeletionAudit,
) -> Result<RetentionReport, LifecycleError> {
    let listed = store.list(prefix).await?;
    let objects: Vec<ObjectMeta> = match prefix {
        Some(prefix) => listed
            .into_iter()
            .filter(|object| object.key.starts_with(prefix))
            .collect(),
        None => listed,
    };
    let plan = RetentionPlan::build(&objects, policy, now);
    let deletion = delete_objects(store, &plan.expire, limits, dry_run, audit).await?;
    Ok(RetentionReport {
        retained: plan.retained,
        unknown_age: plan.unknown_age,
        deletion,
    })
}
