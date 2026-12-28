//! Native Ruby access to an independently retained cluster user inspection.
//!
//! Layer: edges.
//! - **Owns.** Typed Ruby user-inspection getters and independent value ownership.
//! - **Depends on.** The shared host user inspection and magnus.
//! - **Must not know.** Display parsing, password credentials or storage internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns native Ruby cluster user inspection views")
)]

use magnus::{
    DataTypeFunctions, Error, RArray, RHash, RModule, Ruby, TypedData, method, prelude::*,
};
use meticulous::ResultExt as _;
use nervix_client_host as host;

use crate::enums::{UserAccessStatus, UserInspectionKind, UserInspectionRefusal};

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::UserInspection", free_immediately)]
pub(crate) struct UserInspection {
    owner: host::UserInspection,
}

impl UserInspection {
    pub(crate) fn new(owner: host::UserInspection) -> Self {
        Self { owner }
    }

    fn kind(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || UserInspectionKind::code(self.owner.kind()))
    }

    fn json(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.owner.json())
    }

    fn revision(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || self.owner.revision())
    }

    fn current_user(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.owner.current_user())
    }

    fn name(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.owner.name())
    }

    fn status(&self) -> Result<Option<i32>, Error> {
        crate::errors::guarded_value(None, || self.owner.status().map(UserAccessStatus::code))
    }

    fn declaration(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.owner.declaration())
    }

    fn next_after(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.owner.next_after())
    }

    fn users(&self) -> Result<RArray, Error> {
        crate::errors::guarded(None, || {
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            let entries = ruby.ary_new_capa(self.owner.user_count());
            for entry in self.owner.users() {
                let row = ruby.hash_new();
                row.aset("name", entry.name.as_str())?;
                row.aset(
                    "status",
                    UserAccessStatus::code(host::UserAccessStatus::from(entry.status)),
                )?;
                entries.push(row)?;
            }
            Ok(entries)
        })
    }

    fn labels(&self) -> Result<Option<RHash>, Error> {
        crate::errors::guarded(None, || {
            let Some(labels) = self.owner.labels() else {
                return Ok(None);
            };
            let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
            let map = ruby.hash_new();
            for (key, value) in labels.iter() {
                map.aset(key.as_str(), value)?;
            }
            Ok(Some(map))
        })
    }

    fn policy_revision(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || self.owner.policy_revision())
    }

    fn max_count(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || self.owner.policy().map(|p| p.limits.count))
    }

    fn max_key_bytes(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || self.owner.policy().map(|p| p.limits.key_bytes))
    }

    fn max_value_bytes(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || self.owner.policy().map(|p| p.limits.value_bytes))
    }

    fn max_bytes(&self) -> Result<Option<u64>, Error> {
        crate::errors::guarded_value(None, || self.owner.policy().map(|p| p.limits.bytes))
    }

    fn refusal(&self) -> Result<Option<i32>, Error> {
        crate::errors::guarded_value(None, || {
            self.owner.refusal().map(UserInspectionRefusal::code)
        })
    }

    fn refusal_detail(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.owner.refusal_detail())
    }
}

pub(crate) fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
    let class = crate::class(ruby, module, "UserInspection")?;
    class.define_method("kind", method!(UserInspection::kind, 0))?;
    class.define_method("json", method!(UserInspection::json, 0))?;
    class.define_method("revision", method!(UserInspection::revision, 0))?;
    class.define_method("current_user", method!(UserInspection::current_user, 0))?;
    class.define_method("name", method!(UserInspection::name, 0))?;
    class.define_method("status", method!(UserInspection::status, 0))?;
    class.define_method("declaration", method!(UserInspection::declaration, 0))?;
    class.define_method("next_after", method!(UserInspection::next_after, 0))?;
    class.define_method("users", method!(UserInspection::users, 0))?;
    class.define_method("labels", method!(UserInspection::labels, 0))?;
    class.define_method(
        "policy_revision",
        method!(UserInspection::policy_revision, 0),
    )?;
    class.define_method("max_count", method!(UserInspection::max_count, 0))?;
    class.define_method("max_key_bytes", method!(UserInspection::max_key_bytes, 0))?;
    class.define_method(
        "max_value_bytes",
        method!(UserInspection::max_value_bytes, 0),
    )?;
    class.define_method("max_bytes", method!(UserInspection::max_bytes, 0))?;
    class.define_method("refusal", method!(UserInspection::refusal, 0))?;
    class.define_method("refusal_detail", method!(UserInspection::refusal_detail, 0))?;
    Ok(())
}
