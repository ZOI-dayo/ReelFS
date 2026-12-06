// Windows WinFSP adapter placeholder (Phase 4)
use crate::fs::VirtualMediaFs;
use std::sync::Arc;

pub fn mount_winfsp<F: VirtualMediaFs>(_fs: Arc<F>, _mountpoint: &str) -> anyhow::Result<()> {
    anyhow::bail!("WinFSP support is planned for Phase 4")
}
