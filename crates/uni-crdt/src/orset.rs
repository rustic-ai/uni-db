// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use crate::CrdtMerge;
use crate::validate::{CrdtInvariant, Validate};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use std::hash::Hash;
use uuid::Uuid;

/// A causal dot: `(actor id, per-actor monotonic counter)`. Globally unique by
/// construction — a given actor never re-issues a counter.
pub type Dot = (String, u64);

/// Mint a fresh, globally-unique actor id for a replica.
fn new_actor() -> String {
    Uuid::new_v4().to_string()
}

/// An Observed-Remove Set, implemented as an **ORSWOT** (Observed-Remove Set
/// Without Tombstones).
///
/// Conflict resolution is add-wins (a concurrent add + remove leaves the element
/// present). Unlike a classic tombstone-based OR-Set, this representation is
/// **tombstone-free**: element provenance is tracked with causal *dots*
/// `(actor, counter)` plus a *version vector* recording the highest counter seen
/// per actor. `remove` simply drops the element's dots; `merge` keeps a dot when
/// both replicas still hold it, or when the *other* replica's version vector has
/// not yet observed it (i.e. it is a genuinely new add, not a remove). State is
/// therefore bounded by the number of *live* elements and participating actors,
/// not by the total number of operations ever performed.
///
/// ## Wire format & backward compatibility
///
/// Serialized (v2) shape is `{ dots, vv }`. Legacy v1 payloads
/// (`{ elements, tombstones }`, opaque `Uuid` tags) are still accepted on
/// decode and upgraded deterministically (see `upgrade_v1`). A payload mixing
/// both shapes is refused. The per-replica `actor` is runtime-only and never
/// serialized: it is minted fresh on construction and on decode, so two
/// processes loading the same persisted blob never add under a shared actor id.
///
/// # Invariants ([`Validate`], checked on every decode)
///
/// - Every dot's counter is at least 1 and at most `vv[actor]` (so its actor is
///   in the version vector). A dot beyond the version vector would survive a
///   later remove followed by a merge with the pre-remove state (#369).
/// - Each dot belongs to one element.
/// - No element has an empty dot set and no version-vector entry is 0
///   (decoders normalize both away; they carry no meaning).
///
/// # Actor identity
///
/// `clone()` copies the actor id. Two copies that both `add` mint the same
/// dots, and merging them breaks the one-element-per-dot invariant. Use
/// [`fork`](Self::fork) for a replica that will be mutated independently.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    try_from = "ORSetWire<T>",
    into = "ORSetWireV2<T>",
    bound(
        serialize = "T: Serialize + Hash + Eq + Clone",
        deserialize = "T: Deserialize<'de> + Hash + Eq + Clone"
    )
)]
pub struct ORSet<T: Hash + Eq + Clone> {
    /// element -> set of causal dots that currently keep it present.
    dots: FxHashMap<T, FxHashSet<Dot>>,
    /// version vector: actor -> highest counter observed from that actor.
    vv: FxHashMap<String, u64>,
    /// This replica's actor id. Runtime-only (not serialized).
    actor: String,
}

impl<T: Hash + Eq + Clone> Default for ORSet<T> {
    fn default() -> Self {
        Self {
            dots: FxHashMap::default(),
            vv: FxHashMap::default(),
            actor: new_actor(),
        }
    }
}

impl<T: Hash + Eq + Clone> ORSet<T> {
    /// Create a new, empty ORSet with a fresh replica actor id.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create an independent replica: an exact copy of the observed state but
    /// with a **new** actor id. Use this — not `clone()` — when forking a set so
    /// that the two replicas can be mutated concurrently and later merged
    /// without minting colliding dots. (`clone()` is an exact snapshot copy,
    /// including the actor id.)
    pub fn fork(&self) -> Self {
        let mut forked = self.clone();
        forked.actor = new_actor();
        forked
    }

    /// Add an element. Mints a fresh dot under this replica's actor that
    /// supersedes any earlier dots for the element, and returns it.
    pub fn add(&mut self, element: T) -> Dot {
        let counter = self.vv.entry(self.actor.clone()).or_insert(0);
        *counter = counter
            .checked_add(1)
            .expect("ORSet actor counter overflowed u64");
        let dot: Dot = (self.actor.clone(), *counter);
        let mut set = FxHashSet::default();
        set.insert(dot.clone());
        // A new add supersedes the element's prior dots on this replica;
        // concurrent dots from other replicas are reconciled in `merge`.
        self.dots.insert(element, set);
        dot
    }

    /// Remove an element by dropping its dots. No tombstone is retained: the
    /// version vector already records these dots as "observed", so a stale copy
    /// of them cannot resurrect the element on merge, while a concurrent add
    /// (a dot the remover never saw) still wins.
    pub fn remove(&mut self, element: &T) {
        self.dots.remove(element);
    }

    /// Check if an element is in the set (present iff it has at least one dot).
    pub fn contains(&self, element: &T) -> bool {
        self.dots.get(element).is_some_and(|dots| !dots.is_empty())
    }

    /// Returns a vector of all visible elements in the set.
    pub fn elements(&self) -> Vec<T> {
        self.dots
            .iter()
            .filter(|(_, dots)| !dots.is_empty())
            .map(|(elem, _)| elem.clone())
            .collect()
    }

    /// Returns the number of visible elements.
    pub fn len(&self) -> usize {
        self.dots.values().filter(|dots| !dots.is_empty()).count()
    }

    /// Returns true if the set has no visible elements.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Semantic equality: two replicas are equal when they hold the same observed
/// state, regardless of their (runtime-only) actor ids.
impl<T: Hash + Eq + Clone> PartialEq for ORSet<T> {
    fn eq(&self, other: &Self) -> bool {
        self.dots == other.dots && self.vv == other.vv
    }
}

impl<T: Hash + Eq + Clone> CrdtMerge for ORSet<T> {
    fn merge(&mut self, other: &Self) {
        // Union of element keys across both replicas. Per-key reconciliation is
        // order-independent, so a plain dedup'd set of keys suffices.
        let keys: FxHashSet<T> = self.dots.keys().chain(other.dots.keys()).cloned().collect();

        let empty: FxHashSet<Dot> = FxHashSet::default();
        for key in keys {
            // Clone self's dots for this key so we can mutate `self.dots` below.
            let sd: FxHashSet<Dot> = self.dots.get(&key).cloned().unwrap_or_default();
            let od: &FxHashSet<Dot> = other.dots.get(&key).unwrap_or(&empty);

            let mut surviving: FxHashSet<Dot> = FxHashSet::default();
            // Dots both replicas still hold are kept.
            surviving.extend(sd.intersection(od).cloned());
            // Self-only dots survive unless `other` has already observed them
            // (observed-but-absent ⇒ removed by other).
            surviving.extend(
                sd.difference(od)
                    .filter(|d| d.1 > other.vv.get(&d.0).copied().unwrap_or(0))
                    .cloned(),
            );
            // Symmetric: other-only dots survive unless self has observed them.
            surviving.extend(
                od.difference(&sd)
                    .filter(|d| d.1 > self.vv.get(&d.0).copied().unwrap_or(0))
                    .cloned(),
            );

            if surviving.is_empty() {
                self.dots.remove(&key);
            } else {
                self.dots.insert(key, surviving);
            }
        }

        // Join the version vectors (pointwise max).
        for (actor, &counter) in &other.vv {
            let entry = self.vv.entry(actor.clone()).or_insert(0);
            *entry = (*entry).max(counter);
        }
    }
}

// --- Serialization wire formats -------------------------------------------

/// v2 on-disk shape (the only form we *write*).
#[derive(Serialize)]
#[serde(bound(serialize = "T: Serialize + Hash + Eq + Clone"))]
struct ORSetWireV2<T: Hash + Eq + Clone> {
    dots: FxHashMap<T, FxHashSet<Dot>>,
    vv: FxHashMap<String, u64>,
}

impl<T: Hash + Eq + Clone> From<ORSet<T>> for ORSetWireV2<T> {
    fn from(set: ORSet<T>) -> Self {
        ORSetWireV2 {
            dots: set.dots,
            vv: set.vv,
        }
    }
}

/// Decode shape accepting v2 (`dots`/`vv`) and legacy v1
/// (`elements`/`tombstones`) payloads. All fields are optional so a payload
/// carrying only one shape's fields deserializes; carrying fields of both
/// shapes is refused.
#[derive(Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de> + Hash + Eq + Clone"))]
struct ORSetWire<T: Hash + Eq + Clone> {
    #[serde(default)]
    dots: Option<FxHashMap<T, FxHashSet<Dot>>>,
    #[serde(default)]
    vv: Option<FxHashMap<String, u64>>,
    // Legacy v1 fields (opaque Uuid tags).
    #[serde(default)]
    elements: Option<FxHashMap<T, FxHashSet<Uuid>>>,
    #[serde(default)]
    tombstones: Option<FxHashSet<Uuid>>,
}

/// Actor of the synthetic dot that stands for a legacy v1 tag.
///
/// Derived from the tag itself, so every decode of the same v1 payload, on any
/// replica, mints the same dots, and two v1 replicas that share a tag agree on
/// its dot. A tag is a random `Uuid`, so two unrelated payloads never collide.
fn v1_tag_actor(tag: &Uuid) -> String {
    format!("v1:{tag}")
}

impl<T: Hash + Eq + Clone> TryFrom<ORSetWire<T>> for ORSet<T> {
    type Error = CrdtInvariant;

    fn try_from(wire: ORSetWire<T>) -> Result<Self, CrdtInvariant> {
        let ORSetWire {
            dots,
            vv,
            elements,
            tombstones,
        } = wire;

        if (dots.is_some() || vv.is_some()) && (elements.is_some() || tombstones.is_some()) {
            return Err(CrdtInvariant::new(
                "ORSet",
                "payload mixes v2 fields (dots/vv) with v1 fields (elements/tombstones)",
            ));
        }

        let (mut dots, mut vv) = match (dots, vv) {
            (Some(dots), Some(vv)) => (dots, vv),
            (Some(dots), None) => {
                // #233 compatibility: a v2 payload carrying `dots` but no `vv`.
                // The version vector is derived from the dots: every dot an
                // element carries has been observed. This is a LOWER bound and
                // therefore lossy: an actor whose every dot was removed has no
                // dot left to vouch for it, so its removals are forgotten, and
                // merging this state with an older snapshot that still holds
                // such a dot resurrects that element. The payload does not say
                // what was removed, so nothing better is recoverable; keeping
                // the surviving elements beats decoding an empty set.
                tracing::warn!(
                    "ORSet decode: v2 payload carries `dots` but no `vv`; deriving the version \
                     vector from the observed dots. Removals by actors with no surviving dot \
                     are forgotten and a stale replica can resurrect those elements",
                );
                let mut vv: FxHashMap<String, u64> = FxHashMap::default();
                for tags in dots.values() {
                    for (actor, counter) in tags {
                        let slot = vv.entry(actor.clone()).or_default();
                        *slot = (*slot).max(*counter);
                    }
                }
                (dots, vv)
            }
            // No dots is a legitimate state (everything removed): the version
            // vector alone decodes faithfully to an empty set.
            (None, Some(vv)) => (FxHashMap::default(), vv),
            (None, None) => upgrade_v1(elements, tombstones),
        };

        // Normalize what carries no meaning: an element with no dots is
        // absent, and a version-vector entry at 0 observed nothing.
        dots.retain(|_, d| !d.is_empty());
        vv.retain(|_, c| *c != 0);

        let set = ORSet {
            dots,
            vv,
            actor: new_actor(),
        };
        set.validate()?;
        Ok(set)
    }
}

/// v1 to v2 upgrade.
///
/// Each live v1 tag becomes the dot `(v1:<tag>, 1)`, and every tag the payload
/// mentions (live or tombstoned) is recorded as observed in the version
/// vector. Dots are a pure function of the payload: two decodes of the same
/// bytes agree, so a remove on one copy is honored when merged with the other.
/// (Minting a fresh actor per decode, as earlier releases did, made the two
/// copies disagree on dot identity and the removed element came back.)
/// Recording tombstoned tags keeps a removal on one v1 replica effective
/// against another v1 replica that still holds the tag live.
fn upgrade_v1<T: Hash + Eq + Clone>(
    elements: Option<FxHashMap<T, FxHashSet<Uuid>>>,
    tombstones: Option<FxHashSet<Uuid>>,
) -> (FxHashMap<T, FxHashSet<Dot>>, FxHashMap<String, u64>) {
    let tombstones = tombstones.unwrap_or_default();
    let mut dots: FxHashMap<T, FxHashSet<Dot>> = FxHashMap::default();
    let mut vv: FxHashMap<String, u64> = FxHashMap::default();
    for tag in &tombstones {
        vv.insert(v1_tag_actor(tag), 1);
    }
    for (elem, tags) in elements.unwrap_or_default() {
        let mut live: FxHashSet<Dot> = FxHashSet::default();
        for tag in &tags {
            let actor = v1_tag_actor(tag);
            vv.insert(actor.clone(), 1);
            if !tombstones.contains(tag) {
                live.insert((actor, 1));
            }
        }
        if !live.is_empty() {
            dots.insert(elem, live);
        }
    }
    (dots, vv)
}

impl<T: Hash + Eq + Clone> Validate for ORSet<T> {
    fn validate(&self) -> Result<(), CrdtInvariant> {
        const NAME: &str = "ORSet";
        let mut seen: FxHashSet<&Dot> = FxHashSet::default();
        for dots in self.dots.values() {
            if dots.is_empty() {
                return Err(CrdtInvariant::new(NAME, "an element has an empty dot set"));
            }
            for dot in dots {
                let (actor, counter) = dot;
                if *counter == 0 {
                    return Err(CrdtInvariant::new(
                        NAME,
                        format!("dot ({actor:?}, 0): counters start at 1"),
                    ));
                }
                match self.vv.get(actor) {
                    None => {
                        return Err(CrdtInvariant::new(
                            NAME,
                            format!(
                                "dot ({actor:?}, {counter}): actor missing from the version vector"
                            ),
                        ));
                    }
                    Some(seen_up_to) if counter > seen_up_to => {
                        return Err(CrdtInvariant::new(
                            NAME,
                            format!(
                                "dot ({actor:?}, {counter}) is beyond the version vector \
                                 ({seen_up_to}): a later remove could not suppress it"
                            ),
                        ));
                    }
                    Some(_) => {}
                }
                if !seen.insert(dot) {
                    return Err(CrdtInvariant::new(
                        NAME,
                        format!("dot ({actor:?}, {counter}) belongs to more than one element"),
                    ));
                }
            }
        }
        if let Some((actor, _)) = self.vv.iter().find(|(_, c)| **c == 0) {
            return Err(CrdtInvariant::new(
                NAME,
                format!("version vector entry for {actor:?} is 0"),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {

    /// A v2 payload missing `vv` must keep its elements, not decode as empty.
    ///
    /// #233 Tier 1. `From<ORSetWire>` matched `(Some(dots), Some(vv))` with a
    /// permissive `if let`, so a payload carrying `dots` but no `vv` fell
    /// through to the v1 upgrade branch — where `elements` is `None` — and
    /// produced an EMPTY set. Total silent element loss for a payload that
    /// plainly identified itself as v2. This crate's own writer always emits
    /// both fields, but the decoder accepts foreign bytes.
    #[test]
    fn a_v2_payload_without_a_version_vector_keeps_its_elements() {
        let mut set: ORSet<String> = ORSet::new();
        set.add("alpha".to_owned());
        set.add("beta".to_owned());

        // Round-trip through JSON and drop `vv`, leaving a half-populated v2.
        let full = serde_json::to_value(&set).expect("serializes");
        let dots = full.get("dots").expect("v2 payload carries dots").clone();
        let half = serde_json::json!({ "dots": dots });

        let decoded: ORSet<String> = serde_json::from_value(half).expect("decodes");
        let mut got: Vec<String> = decoded.elements();
        got.sort();
        assert_eq!(
            got,
            vec!["alpha".to_owned(), "beta".to_owned()],
            "a v2 payload without `vv` must keep its elements; an empty set here is total \
             silent element loss"
        );
    }
    use super::*;
    use crate::Crdt;

    #[test]
    fn test_add_remove() {
        let mut os = ORSet::new();
        os.add("apple".to_string());
        assert!(os.contains(&"apple".to_string()));

        os.remove(&"apple".to_string());
        assert!(!os.contains(&"apple".to_string()));
    }

    #[test]
    fn test_add_wins() {
        let mut a = ORSet::new();
        a.add("apple".to_string());

        // Fork to an independent replica (new actor) before diverging.
        let mut b = a.fork();
        b.remove(&"apple".to_string());

        // Concurrent add on 'a'.
        a.add("apple".to_string());

        a.merge(&b);

        // Add wins: a's new dot was never observed by b, so b's remove can't
        // suppress it.
        assert!(a.contains(&"apple".to_string()));
    }

    #[test]
    fn test_merge() {
        let mut a = ORSet::new();
        a.add(1);
        a.add(2);

        let mut b = ORSet::new();
        b.add(2);
        b.add(3);

        a.merge(&b);

        let elements = a.elements();
        assert!(elements.contains(&1));
        assert!(elements.contains(&2));
        assert!(elements.contains(&3));
        assert_eq!(elements.len(), 3);
    }

    #[test]
    fn merge_is_commutative_and_idempotent() {
        let mut a = ORSet::new();
        a.add("x".to_string());
        let mut b = a.fork();
        b.add("y".to_string());
        b.remove(&"x".to_string());

        let mut ab = a.clone();
        ab.merge(&b);
        let mut ba = b.clone();
        ba.merge(&a);
        assert_eq!(ab, ba, "merge must be commutative");

        // Idempotent: merging again changes nothing.
        let mut ab2 = ab.clone();
        ab2.merge(&b);
        assert_eq!(ab, ab2, "merge must be idempotent");
    }

    /// The core H10 fix: serialized state stays bounded under churn instead of
    /// growing with the number of operations (the old tombstone set leaked).
    #[test]
    fn serialized_size_bounded_under_churn() {
        let mut a = ORSet::new();
        let mut b = a.fork();

        let size_after =
            |set: &ORSet<String>| -> usize { Crdt::ORSet(set.clone()).to_msgpack().unwrap().len() };

        // Churn the same element many times across two replicas + merge.
        for _ in 0..1000 {
            a.add("k".to_string());
            a.remove(&"k".to_string());
            b.add("k".to_string());
            b.remove(&"k".to_string());
            a.merge(&b);
            b.merge(&a);
        }

        // Two actors, no live elements → tiny, O(actors) state. The old
        // tombstone-based ORSet grew ~4000 dead tags here.
        let bytes = size_after(&a);
        assert!(
            bytes < 256,
            "serialized churned ORSet should stay small, got {bytes} bytes"
        );
        assert!(a.is_empty());
    }

    /// Legacy v1 `{elements, tombstones}` payloads must still decode, recovering
    /// exactly the live element set and dropping tombstoned ones.
    #[test]
    fn v1_payload_decodes_and_upgrades() {
        // Hand-built v1 JSON: "live" present, "dead" tombstoned.
        let v1 = serde_json::json!({
            "t": "os",
            "d": {
                "elements": {
                    "live": ["6f9619ff-8b86-d011-b42d-00cf4fc964ff"],
                    "dead": ["7f9619ff-8b86-d011-b42d-00cf4fc964ff"]
                },
                "tombstones": ["7f9619ff-8b86-d011-b42d-00cf4fc964ff"]
            }
        });

        let crdt: Crdt = serde_json::from_value(v1).expect("v1 payload must decode");
        let Crdt::ORSet(os) = crdt else {
            panic!("expected ORSet");
        };
        assert!(os.contains(&"live".to_string()), "live element preserved");
        assert!(
            !os.contains(&"dead".to_string()),
            "tombstoned element dropped"
        );
        assert_eq!(os.len(), 1);

        // And it re-serializes in the v2 shape.
        let json = serde_json::to_value(Crdt::ORSet(os)).unwrap();
        let d = json.get("d").unwrap();
        assert!(d.get("dots").is_some(), "re-serializes as v2 (dots)");
        assert!(d.get("vv").is_some(), "re-serializes as v2 (vv)");
    }

    #[test]
    fn v2_roundtrip_preserves_visibility() {
        let mut os = ORSet::new();
        os.add("a".to_string());
        os.add("b".to_string());
        os.remove(&"b".to_string());

        let bytes = Crdt::ORSet(os.clone()).to_msgpack().unwrap();
        let Crdt::ORSet(decoded) = Crdt::from_msgpack(&bytes).unwrap() else {
            panic!("expected ORSet");
        };
        assert!(decoded.contains(&"a".to_string()));
        assert!(!decoded.contains(&"b".to_string()));
        assert_eq!(os, decoded, "v2 round-trip is state-preserving");
    }

    // ---- #369 verification -------------------------------------------------

    fn decode(v: serde_json::Value) -> Result<ORSet<String>, serde_json::Error> {
        serde_json::from_value::<ORSet<String>>(v)
    }

    /// Control (vv covers the dot) vs. inconsistent (live dot (a,2) beyond vv
    /// a:1). Remove x, merge back the unchanged pre-remove snapshot: x must stay
    /// removed — the snapshot holds no add the remover did not observe.
    #[test]
    fn issue_369_inconsistent_vv_resurrects_removed_element() {
        let x = "x".to_string();
        let mut present_after = Vec::new();
        for counter in [2u64, 1] {
            let wire = serde_json::json!({"dots": {"x": [["a", 2]]}, "vv": {"a": counter}});
            // P3: the inconsistent payload (vv a:1) is refused at decode, so
            // there is no state for a stale merge to resurrect `x` in; a
            // refusal therefore counts as "x not present".
            let Ok(mut set) = decode(wire) else {
                present_after.push((counter, false));
                continue;
            };
            let stale = set.clone();
            assert!(set.contains(&x));
            set.remove(&x);
            set.merge(&stale);
            present_after.push((counter, set.contains(&x)));
        }
        assert_eq!(
            present_after,
            vec![(2, false), (1, false)],
            "(vv counter, x present after remove + stale merge)"
        );
    }

    /// Same shape through the `Crdt` enum tag the storage layer decodes.
    #[test]
    fn issue_369_inconsistent_vv_accepted_via_crdt_enum() {
        let wire = serde_json::json!({"t": "os", "d": {"dots": {"x": [["a", 2]]}, "vv": {"a": 1}}});
        let decoded = serde_json::from_value::<crate::Crdt>(wire);
        assert!(
            decoded.is_err(),
            "Crdt decode accepted a live dot beyond its vv"
        );
    }

    /// One live dot attached to two elements.
    #[test]
    fn issue_369_duplicate_live_dot_accepted() {
        let wire = serde_json::json!({"dots": {"x": [["a", 1]], "y": [["a", 1]]}, "vv": {"a": 1}});
        assert!(
            decode(wire).is_err(),
            "decoder accepted one dot on two elements"
        );
    }

    /// Zero-counter dot: present after decode, but merging with an EMPTY set
    /// (which should be a no-op) drops it, since `0 > other.vv (0)` is false.
    #[test]
    fn issue_369_zero_counter_dot_dropped_by_merge_with_empty() {
        let wire = serde_json::json!({"dots": {"x": [["a", 0]]}, "vv": {"a": 0}});
        // P3: a zero-counter dot is refused at decode (counters start at 1),
        // which is the fix; a decoder that accepted it would have to keep it
        // through a merge with an empty set, as asserted below.
        let Ok(mut set) = decode(wire) else {
            return;
        };
        let x = "x".to_string();
        let before = set.contains(&x);
        set.merge(&ORSet::new());
        assert_eq!(
            (before, set.contains(&x)),
            (true, true),
            "merge with empty changed the set"
        );
    }

    fn xorshift(state: &mut u64) -> u64 {
        let mut x = *state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *state = x;
        x
    }

    /// dots <= vv and dot uniqueness across elements.
    fn consistent(s: &ORSet<String>) -> bool {
        let mut seen = FxHashSet::default();
        s.dots.values().flatten().all(|d| {
            d.1 > 0 && d.1 <= s.vv.get(&d.0).copied().unwrap_or(0) && seen.insert(d.clone())
        })
    }

    /// Randomized shared-history check: replicas forked from a common base,
    /// random add/remove/deliver. Checks the merge laws, convergence over all 6
    /// delivery orders, and that every API-produced state satisfies the
    /// invariant the decoder does not check (reachability of #369's input).
    #[test]
    fn issue_369_randomized_merge_laws_and_invariant() {
        let mut seed: u64 = 0xD1B5_4A32_D192_ED03;
        let (mut comm, mut assoc, mut idem, mut order, mut inconsistent) = (0, 0, 0, 0, 0);
        // Miri interprets ~10^4x slower than a native debug run: the full 2000
        // trials take ~0.3-0.5 s natively and ran past 45 minutes under miri,
        // beyond the nightly miri job's 90-minute budget. The miri lane looks
        // for undefined behaviour, which a few trials exercise; every native
        // lane still runs all 2000. Set here, not by env var: miri hides the
        // environment.
        let trials = if cfg!(miri) { 20 } else { 2000 };
        for _ in 0..trials {
            let mut base: ORSet<String> = ORSet::new();
            base.add("p".into());
            let mut reps = [base.fork(), base.fork(), base.fork()];
            for _ in 0..12 {
                let i = (xorshift(&mut seed) % 3) as usize;
                let e = ["p", "q", "r"][(xorshift(&mut seed) % 3) as usize].to_string();
                match xorshift(&mut seed) % 3 {
                    0 => {
                        reps[i].add(e);
                    }
                    1 => reps[i].remove(&e),
                    _ => {
                        let j = (xorshift(&mut seed) % 3) as usize;
                        let o = reps[j].clone();
                        reps[i].merge(&o);
                    }
                }
                if reps.iter().any(|r| !consistent(r)) {
                    inconsistent += 1;
                }
            }
            let m = |x: &ORSet<String>, y: &ORSet<String>| {
                let mut r = x.clone();
                r.merge(y);
                r
            };
            let (a, b, c) = (&reps[0], &reps[1], &reps[2]);
            if m(a, b) != m(b, a) {
                comm += 1;
            }
            if m(&m(a, b), c) != m(a, &m(b, c)) {
                assoc += 1;
            }
            if m(a, a) != *a {
                idem += 1;
            }
            let perms = [
                [0, 1, 2],
                [0, 2, 1],
                [1, 0, 2],
                [1, 2, 0],
                [2, 0, 1],
                [2, 1, 0],
            ];
            let res: Vec<ORSet<String>> = perms
                .iter()
                .map(|p| m(&m(&reps[p[0]], &reps[p[1]]), &reps[p[2]]))
                .collect();
            if res.iter().any(|r| *r != res[0]) {
                order += 1;
            }
        }
        assert!(
            comm + assoc + idem + order + inconsistent == 0,
            "of {trials} trials: commutativity={comm} associativity={assoc} \
             idempotence={idem} delivery-order-divergence={order} \
             api-produced-inconsistent-states={inconsistent}"
        );
    }
}
