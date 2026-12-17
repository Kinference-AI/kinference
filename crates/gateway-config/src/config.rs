use crate::backend::Backend;
use crate::bind::Bind;
use crate::extension::Extension;
use crate::secret::Secret;

#[derive(Debug, Clone)]
pub struct GatewayConfig {
    pub name: String,
    pub binds: Vec<Bind>,
    pub backends: Vec<Backend>,
    pub secrets: Vec<Secret>,
    pub extensions: Vec<Extension>,
}
