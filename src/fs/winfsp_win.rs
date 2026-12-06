// Windows WinFSP adapter placeholder (Phase 4)
use std::sync::Arc;
use crate::fs::VirtualMediaFs;

pub fn mount_winfsp<F: VirtualMediaFs>(_fs: Arc<F>, _mountpoint: &str) -> anyhow::Result<()> {
    anyhow::bail!("WinFSP support is planned for Phase 4")
}
