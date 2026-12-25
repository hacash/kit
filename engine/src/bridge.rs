use std::sync::Arc;

#[cfg(test)]
use base::action::HookList;
use base::hostbridge::{ExtCallOut, ExtPolicy, ExtSpec, HostBridge, HostFrame};
use base::ledger::Ledger;
use sys::{codes, errc, Ret};
use vmwire::HostCatalog;
pub trait HostRowSet: Send + Sync {
    fn rt_rows(&self) -> &'static [RtHostRow] {
        &[]
    }

    /// Runtime Ext-A execution with the active HVM frame, full kind, and
    /// raw action body after the two-byte kind prefix. Decode it fully before
    /// execution. Catalog parameter metadata is not a wire schema.
    fn rt_exec(
        &self,
        _ctx: &mut dyn Ledger,
        _frame: &HostFrame,
        _kind: u16,
        _body: Vec<u8>,
    ) -> Ret<ExtCallOut> {
        Err(errc(codes::UNSUPPORTED, "chain has no host action table"))
    }
}

/// One runtime Ext-A host row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RtHostRow {
    pub name: &'static str,
    /// Full Ext-A kind `(family << 8) | id` (rt VM: ACTION=0x00,
    /// ACTVIEW=0x06, ACTENV=0x07).
    pub kind: u16,
    /// Allowed-call policy (old `VmHostAllowedPolicy`).
    pub policy: ExtPolicy,
    /// Return value type (old `VmValueType`).
    pub ret: vmwire::rt::ValueTy,
}

/// The engine's host bridge: sealed catalog + leaf row table. Built once at
/// `Engine::open` after the seal check (`catalog_agrees_with`), and handed
/// to every per-tx `VM` as `Arc<dyn HostBridge>`.
pub struct EngineBridge {
    catalog: Arc<HostCatalog>,
    rows: Arc<dyn HostRowSet>,
}

impl EngineBridge {
    /// New bridge over a sealed catalog and a leaf table. The caller
    /// (Engine::open) runs [`EngineBridge::catalog_agrees_with`] first;
    /// construction itself does not re-check.
    pub fn new(catalog: Arc<HostCatalog>, rows: Arc<dyn HostRowSet>) -> Self {
        EngineBridge { catalog, rows }
    }

    /// The bridge's sealed catalog (test observability).
    pub fn catalog(&self) -> &HostCatalog {
        &self.catalog
    }

    /// The bridge's leaf row table (test observability).
    pub fn rows(&self) -> &dyn HostRowSet {
        self.rows.as_ref()
    }

    /// Seal check (ENGINE-ARCH section 3.1 step 2): every leaf row id must
    /// exist in the sealed catalog with the SAME declared return type. A
    /// mismatch is an assembly error and refuses `Engine::open`.
    pub fn catalog_agrees_with(catalog: &HostCatalog, rows: &dyn HostRowSet) -> Ret<()> {
        for row in rows.rt_rows() {
            let desc = catalog.get_kind(row.kind).ok_or_else(|| {
                errc(
                    codes::MISSING_REGISTRY_ENTRY,
                    format!(
                        "leaf rt host row {} (kind {:#06x}) is missing from the sealed host catalog",
                        row.name, row.kind
                    ),
                )
            })?;
            if desc.ret != row.ret {
                return Err(errc(
                    codes::INVALID_FORMAT,
                    format!(
                        "leaf rt host row {} (kind {:#06x}) return type mismatch: catalog {:?}, leaf table {:?}",
                        row.name, row.kind, desc.ret, row.ret
                    ),
                ));
            }
        }
        Ok(())
    }
}

impl HostBridge for EngineBridge {
    fn ext_spec(&self, kind: u16) -> Ret<Option<ExtSpec>> {
        let rows = self.rows.rt_rows();
        if rows.is_empty() {
            return Ok(None);
        }
        let row = rows.iter().find(|r| r.kind == kind).ok_or_else(|| {
            errc(
                codes::MISSING_REGISTRY_ENTRY,
                format!("host action row kind {kind:#06x} is not on the leaf host-call table"),
            )
        })?;
        Ok(Some(ExtSpec { policy: row.policy, ret: row.ret }))
    }

    fn ext_call(
        &self,
        ctx: &mut dyn Ledger,
        frame: &HostFrame,
        kind: u16,
        body: Vec<u8>,
    ) -> Ret<ExtCallOut> {
        self.rows.rt_exec(ctx, frame, kind, body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vmwire::rt::ValueTy;
    use vmwire::HostRowDesc;

    struct RtRows;

    impl HostRowSet for RtRows {
        fn rt_rows(&self) -> &'static [RtHostRow] {
            &[
                RtHostRow {
                    name: "check",
                    kind: 0x0601,
                    policy: ExtPolicy::ViewOnly,
                    ret: ValueTy::Bool,
                },
                RtHostRow {
                    name: "address",
                    kind: 0x0701,
                    policy: ExtPolicy::Any,
                    ret: ValueTy::Address,
                },
            ]
        }

        fn rt_exec(
            &self,
            _ctx: &mut dyn Ledger,
            frame: &HostFrame,
            kind: u16,
            body: Vec<u8>,
        ) -> Ret<ExtCallOut> {
            assert_eq!(kind, 0x0601);
            assert_eq!(body, b"caller data");
            assert_eq!(*frame, test_frame());
            Ok(ExtCallOut { gas: 19, ret: vec![1], hooks: HookList::default() })
        }
    }

    fn test_frame() -> HostFrame {
        use field::Address;
        use vmwire::rt::{callsite::EffectMode, ContractAddress, EntryKind, ExecCtx};

        let addr = |tag| {
            let mut bytes = [tag; Address::SIZE];
            bytes[0] = Address::VERSION_CONTRACT;
            ContractAddress::from_addr(Address::from(bytes)).unwrap()
        };
        HostFrame {
            context_addr: addr(1).to_addr(),
            this_contract: Some(addr(1)),
            code_contract: Some(addr(2)),
            exec: ExecCtx::new(EntryKind::Abst, EffectMode::Edit, 2),
        }
    }

    #[test]
    fn runtime_bridge_passes_frame_and_body_to_the_leaf() {
        let mut catalog = HostCatalog::builder();
        catalog
            .add(HostRowDesc::raw(0x0601, "check", ValueTy::Bool))
            .unwrap();
        let catalog = catalog.seal_kinds(&[0x0601]).unwrap();
        let bridge = EngineBridge::new(Arc::new(catalog), Arc::new(RtRows));
        let mut ctx = base::context::TestContext::new();
        let out =
            bridge.ext_call(&mut *ctx, &test_frame(), 0x0601, b"caller data".to_vec()).unwrap();
        assert_eq!(out.gas, 19);
        assert_eq!(out.ret, vec![1]);
        assert!(out.hooks.authorize.is_empty() && out.hooks.receive.is_empty());
    }

    #[test]
    fn rt_catalog_validation_checks_the_shape_for_each_full_kind() {
        let catalog = |check_ret| {
            let mut builder = HostCatalog::builder();
            for (family, name, ret) in [
                (0x06, "check", check_ret),
                (0x07, "address", ValueTy::Address),
            ] {
                builder
                    .add(HostRowDesc::raw(u16::from_be_bytes([family, 1]), name, ret))
                    .unwrap();
            }
            builder.seal_kinds(&[0x0601, 0x0701]).unwrap()
        };
        assert!(EngineBridge::catalog_agrees_with(&catalog(ValueTy::Bool), &RtRows).is_ok());
        let mismatch =
            EngineBridge::catalog_agrees_with(&catalog(ValueTy::Bytes), &RtRows).unwrap_err();
        assert!(mismatch.is(codes::INVALID_FORMAT));
        assert!(mismatch.msg.contains("0x0601"));
    }
}
