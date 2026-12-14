use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap};

use tokio::time::Instant;

use super::{EngineConfig, State};
use crate::{Error, Result};

#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
pub struct AdmissionRefusals {
    pub limit: u64,
    pub share: u64,
    pub capacity: u64,
}

#[derive(Default)]
pub(super) struct Tenant {
    pub bytes: usize,
    last_demand: Option<Instant>,
}

#[derive(Default)]
pub(super) struct Admission {
    pub tenants: HashMap<String, Tenant>,
    pub refusals: AdmissionRefusals,
    pub by_tenant: BTreeMap<String, AdmissionRefusals>,
    pub freezes: u64,
}

impl Admission {
    fn refused(&mut self, tenant: &str, count: fn(&mut AdmissionRefusals) -> &mut u64) {
        *count(&mut self.refusals) += 1;
        // Even a never-admitted tenant can send a permanent refusal. Don't
        // let arbitrary ids grow the diagnostic breakdown without bound.
        if let Some(stats) = self.by_tenant.get_mut(tenant) {
            *count(stats) += 1;
        } else if self.by_tenant.len() < 1024 {
            *count(self.by_tenant.entry(tenant.into()).or_default()) += 1;
        }
    }
}

impl State {
    pub(super) fn check_admission(
        &mut self,
        t: &str,
        b: usize,
        cfg: &EngineConfig,
        flush_needed: &tokio::sync::Notify,
    ) -> Result<()> {
        let a = &mut self.admission;
        let limit = cfg.memtable_hard_limit_bytes;
        let now = Instant::now();
        a.tenants.retain(|_, u| {
            u.bytes != 0
                || u.last_demand
                    .is_some_and(|last| now - last < cfg.tenant_active_window)
        });
        if b > limit {
            a.refused(t, |r| &mut r.limit);
            return Err(Error::InvalidArgument(format!(
                "tenant {t}: accepted rows need {b} bytes, above the {limit}-byte memtable limit; split the batch"
            )));
        }
        let n = a.tenants.len() + usize::from(!a.tenants.contains_key(t));
        let floor = cfg
            .memtable_tenant_floor_bytes
            .unwrap_or(limit / 4)
            .min(limit / n);
        let share = limit - (n - 1) * floor;
        if b > share {
            a.refused(t, |r| &mut r.share);
            return Err(Error::ResourceExhausted(format!(
                "tenant {t}: accepted rows need {b} bytes; the maximum tenant share is {share} bytes while {n} tenants are active"
            )));
        }
        a.tenants.entry(t.into()).or_default().last_demand = Some(now);
        let protected: usize = a
            .tenants
            .iter()
            .filter(|(id, _)| id.as_str() != t)
            .map(|(_, u)| floor.saturating_sub(u.bytes))
            .sum();
        // b <= share and protected <= limit - share, so subtracting both
        // from the limit is safe even if adding the batch to M would overflow.
        let needed = self.mem_bytes.saturating_sub(limit - protected - b);
        if needed == 0 {
            return Ok(());
        }
        a.refused(t, |r| &mut r.capacity);
        self.freeze_for_pressure(t, floor, needed, cfg.memtable_pressure_freeze_min_bytes);
        flush_needed.notify_one();
        Err(Error::ResourceExhausted(format!(
            "tenant {t}: memtable capacity short by {needed} bytes with {protected} bytes protected for other tenants; retry after flush"
        )))
    }

    fn freeze_for_pressure(&mut self, t: &str, floor: usize, mut needed: usize, minimum: usize) {
        let mut credit: HashMap<&str, usize> = self
            .admission
            .tenants
            .iter()
            .map(|(id, u)| {
                (
                    id.as_str(),
                    u.bytes.saturating_sub(if id == t { 0 } else { floor }),
                )
            })
            .collect();
        // Published data is no longer in these queues. Unpublished frozen
        // data, even in a currently running pass, already buys this credit.
        for (key, sm) in &self.mem {
            if let Some(left) = credit.get_mut(key.tenant.as_str()) {
                for mt in &sm.frozen {
                    let useful = mt.bytes.min(*left);
                    needed = needed.saturating_sub(useful);
                    *left -= useful;
                    if needed == 0 {
                        return;
                    }
                }
            }
        }

        let mut choices = BinaryHeap::new();
        for (key, sm) in &self.mem {
            let mt = &sm.active;
            let useful = mt.bytes.min(*credit.get(key.tenant.as_str()).unwrap_or(&0));
            if useful > 0 {
                choices.push((
                    mt.bytes >= minimum,
                    useful,
                    Reverse(mt.created),
                    key.clone(),
                ));
            }
        }
        while let Some((large, ranked, age, key)) = choices.pop() {
            let left = credit.get_mut(key.tenant.as_str()).unwrap();
            let useful = ranked.min(*left);
            if useful == 0 {
                continue;
            }
            if useful < ranked {
                // Freezing another signal from this tenant reduced its credit.
                choices.push((large, useful, age, key));
                continue;
            }
            self.mem.get_mut(&key).unwrap().freeze();
            self.admission.freezes += 1;
            *left -= useful;
            needed = needed.saturating_sub(useful);
            if needed == 0 {
                return;
            }
        }
        // Feasibility (b <= share) means candidate credit covers the deficit.
        debug_assert_eq!(needed, 0);
    }
}
