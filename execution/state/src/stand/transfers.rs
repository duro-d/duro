use std::ops::Bound::{Excluded, Unbounded};

use prost::Message;

use super::Database;
use crate::{Error, FRAME, Result, pb::*};
use TransferPhase::{Activating, Complete, Draining};
use fence_transfer_request::Authority;
use list_placements_request::Filter;
use placement_entry::Assignment;

impl Database {
    pub(super) fn begin(&mut self, r: BeginTransferRequest) -> Result<BeginTransferResponse> {
        self.controller(r.controller_term)?;
        if r.object_id.is_empty() || r.target_worker_id.is_empty() || r.transition_id.is_empty() {
            return Err(Error::InvalidArgument);
        }
        let o = self
            .objects
            .get_mut(&r.object_id)
            .filter(|o| o.created)
            .ok_or(Error::NotFound)?;
        if let Some(t) = o.transfer.as_ref()
            && t.transition_id == r.transition_id
        {
            if t.source.as_ref().and_then(|s| s.owner.as_ref()) != r.source.as_ref()
                || t.target_worker_id != r.target_worker_id
                || o.replaces != r.replaces_transition_id
            {
                return Err(Error::StaleOwner);
            }
            return Ok(BeginTransferResponse {
                transfer: Some(t.clone()),
            });
        }
        if self.transitions.contains(&r.transition_id) || o.owner() != r.source.as_ref() {
            return Err(Error::StaleOwner);
        }
        if let Some(previous) = r.replaces_transition_id.as_ref() {
            if o.phase() != Some(Activating)
                || o.live()
                || o.transfer
                    .as_ref()
                    .is_none_or(|t| t.transition_id != *previous)
            {
                return Err(Error::StaleOwner);
            }
        } else if o.pending() {
            return Err(Error::StaleOwner);
        }
        let source = o.lease.clone();
        let target = if source.is_none() || r.replaces_transition_id.is_some() {
            Some(o.grant(&r.object_id, &r.target_worker_id, self.ttl)?)
        } else {
            None
        };
        let phase = if target.is_some() {
            Activating
        } else {
            Draining
        };
        self.transitions.insert(r.transition_id.clone());
        o.replaces = r.replaces_transition_id;
        o.transfer = Some(PlacementTransfer {
            object_id: r.object_id,
            transition_id: r.transition_id,
            source,
            target_worker_id: r.target_worker_id,
            phase: phase as i32,
            target,
        });
        Ok(BeginTransferResponse {
            transfer: o.transfer.clone(),
        })
    }

    pub(super) fn fence(&mut self, r: FenceTransferRequest) -> Result<FenceTransferResponse> {
        self.controller(r.controller_term)?;
        let source = r.source.ok_or(Error::InvalidArgument)?;
        let authority = r.authority.ok_or(Error::InvalidArgument)?;
        let o = self
            .objects
            .get_mut(&source.object_id)
            .ok_or(Error::StaleOwner)?;
        let t = o.transfer.as_ref().ok_or(Error::StaleOwner)?;
        if t.transition_id != r.transition_id
            || t.source.as_ref().and_then(|s| s.owner.as_ref()) != Some(&source)
        {
            return Err(Error::StaleOwner);
        }
        if t.phase() == Draining {
            if matches!(authority, Authority::RequireExpiredLease(())) && o.live() {
                return Err(Error::Unavailable);
            }
            let target = t.target_worker_id.clone();
            let lease = o.grant(&source.object_id, &target, self.ttl)?;
            let t = o.transfer.as_mut().unwrap();
            t.target = Some(lease);
            t.phase = Activating as i32;
        }
        Ok(FenceTransferResponse {
            transfer: o.transfer.clone(),
        })
    }

    pub(super) fn finish(&mut self, r: FinishTransferRequest) -> Result<FinishTransferResponse> {
        self.controller(r.controller_term)?;
        let target = r.activated_owner.ok_or(Error::InvalidArgument)?;
        let o = self
            .objects
            .get_mut(&target.object_id)
            .ok_or(Error::StaleOwner)?;
        let live = o.live();
        let t = o.transfer.as_mut().ok_or(Error::StaleOwner)?;
        if t.transition_id != r.transition_id
            || t.target.as_ref().and_then(|l| l.owner.as_ref()) != Some(&target)
            || (t.phase() != Complete && (t.phase() != Activating || !live))
        {
            return Err(Error::StaleOwner);
        }
        t.phase = Complete as i32;
        Ok(FinishTransferResponse {})
    }

    pub(super) fn list(&self, mut r: ListPlacementsRequest) -> Result<ListPlacementsResponse> {
        let filter = r.filter.clone().ok_or(Error::InvalidArgument)?;
        if matches!(&filter,Filter::WorkerId(id) if id.is_empty()) {
            return Err(Error::InvalidArgument);
        }
        let after = if r.page_token.is_empty() {
            String::new()
        } else {
            let cursor = ListPlacementsRequest::decode(r.page_token.as_slice())
                .map_err(|_| Error::InvalidArgument)?;
            if cursor.filter != r.filter || cursor.page_token.is_empty() {
                return Err(Error::InvalidArgument);
            }
            String::from_utf8(cursor.page_token).map_err(|_| Error::InvalidArgument)?
        };
        let limit = match r.page_size {
            0 | 129.. => 128,
            n => n as usize,
        };
        let mut response = ListPlacementsResponse::default();
        let mut cursor = Vec::new();
        let mut used = 0;
        for (id, o) in self.objects.range((Excluded(after), Unbounded)) {
            let Some(lease) = o.lease.as_ref() else {
                continue;
            };
            let include = match &filter {
                Filter::Pending(()) => o.pending() || o.reservation.is_some(),
                Filter::Expired(()) => !o.live(),
                Filter::WorkerId(worker) => {
                    o.owner().is_some_and(|s| &s.worker_id == worker)
                        || (o.pending()
                            && o.transfer
                                .as_ref()
                                .is_some_and(|t| &t.target_worker_id == worker))
                }
            };
            if !include {
                continue;
            }
            let assignment = if let Some(res) = o.reservation.as_ref() {
                Assignment::Reservation(res.clone())
            } else if o.pending() {
                Assignment::Transfer(o.transfer.clone().unwrap())
            } else {
                Assignment::Assigned(lease.clone())
            };
            let entry = PlacementEntry {
                assignment: Some(assignment),
            };
            r.page_token = id.as_bytes().to_vec();
            used += entry.encoded_len() + 6;
            if response.placements.len() == limit || used + r.encoded_len() + 6 > FRAME {
                if cursor.is_empty() {
                    return Err(Error::LimitExceeded);
                }
                response.next_page_token = cursor;
                break;
            }
            cursor = r.encode_to_vec();
            response.placements.push(entry);
        }
        Ok(response)
    }
}
