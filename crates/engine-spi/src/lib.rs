//! Tipos independentes de runtime para extensões out-of-process.
//!
//! Esta crate não implementa transporte nem carrega código do plugin. O
//! protocolo versionado está em `proto/internal/plugin.proto`.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProtocolVersion {
    pub major: u16,
    pub minor: u16,
}

pub const CURRENT_PROTOCOL: ProtocolVersion = ProtocolVersion { major: 1, minor: 0 };

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Capability {
    ScalarUdf,
    AggregateUdf,
    DataSourceRead,
    DataSourceWrite,
    Catalog,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PluginDescriptor {
    pub name: String,
    pub version: String,
    pub protocol: ProtocolVersion,
    pub capabilities: Vec<Capability>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Invocation {
    pub operation: String,
    /// Batches Arrow IPC serializados; o núcleo trata o conteúdo como bytes.
    pub arrow_ipc: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InvocationResult {
    pub arrow_ipc: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SpiError {
    PluginUnavailable(String),
    UnsupportedOperation(String),
    ProtocolMismatch {
        expected_major: u16,
        received_major: u16,
    },
    RemoteFailure(String),
}

/// Transporte a implementar por um cliente opcional (por exemplo, Arrow
/// Flight). Uma sessão ausente deve produzir `PluginUnavailable`.
pub trait PluginClient: Send + Sync {
    fn descriptor(&self) -> Result<PluginDescriptor, SpiError>;
    fn invoke(&self, invocation: Invocation) -> Result<InvocationResult, SpiError>;
}
