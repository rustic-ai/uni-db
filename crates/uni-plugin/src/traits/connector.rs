//! Authentication and authorization plugins.

/// Authentication credentials presented to an `AuthProvider`.
#[derive(Clone, Debug)]
pub enum Credentials {
    /// Username + password pair.
    Basic {
        /// Username.
        username: String,
        /// Password.
        password: String,
    },
    /// Bearer token.
    Bearer(String),
    /// mTLS client cert (DER-encoded).
    MtlsCert(Vec<u8>),
}

/// Successfully-authenticated identity.
#[derive(Clone, Debug)]
pub struct Principal {
    /// Identity string (subject id, username, etc.).
    pub id: String,
    /// Group memberships.
    pub groups: Vec<String>,
    /// Capabilities held by this principal.
    ///
    /// Populated by the host's authentication/authorization layer at
    /// principal-construction time — typically the
    /// [`AuthProvider`] / [`AuthzPolicy`] pair resolves group
    /// memberships to a [`crate::CapabilitySet`]. Procedure invocation
    /// paths (e.g.
    /// `uni.plugin.declareProcedure` for `WRITE` mode) gate on
    /// `principal.capabilities.contains_variant(&Capability::...)`.
    pub capabilities: crate::CapabilitySet,
}

impl Principal {
    /// Construct an anonymous principal with no capabilities — the
    /// safe default for unauthenticated paths.
    #[must_use]
    pub fn anonymous() -> Self {
        Self {
            id: "anonymous".to_owned(),
            groups: Vec::new(),
            capabilities: crate::CapabilitySet::new(),
        }
    }

    /// The group of [`Self::unattended`].
    pub const UNATTENDED_GROUP: &'static str = "uni.unattended";

    /// What a stored statement runs as when nobody runs it, such as the
    /// action of a declared trigger: [`Self::anonymous`] to a policy that
    /// tells principals apart by id, in [`Self::UNATTENDED_GROUP`].
    #[must_use]
    pub fn unattended() -> Self {
        Self {
            groups: vec![Self::UNATTENDED_GROUP.to_owned()],
            ..Self::anonymous()
        }
    }
}

/// Authentication failure cause.
#[derive(Clone, Debug, thiserror::Error)]
#[error("authentication failure: {0}")]
pub struct AuthError(pub String);

/// Authentication provider — `AuthProvider::authenticate(creds) -> Principal`.
pub trait AuthProvider: Send + Sync {
    /// Authentication scheme name (`"basic"`, `"bearer"`, `"mtls"`).
    fn scheme(&self) -> &str;

    /// Authenticate the given credentials.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError`] if the credentials are invalid.
    fn authenticate(&self, credentials: &Credentials) -> Result<Principal, AuthError>;
}

/// Authorization action under check.
#[derive(Clone, Debug)]
pub struct Action {
    /// Action verb: `"read"`, `"write"`, `"schema"` or `"dbms"`.
    ///
    /// Derived from what the parsed statement does, never from its text:
    ///
    /// - `"read"`: `MATCH`, `SHOW …`, a `Read` procedure, and a statement
    ///   that does nothing else (`RETURN 1`).
    /// - `"write"`: `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, `FOREACH`,
    ///   `COPY … FROM`, a `Write` procedure, a Locy `DERIVE`, a typed bulk
    ///   write, `CHECKPOINT` and `Session::flush`. It covers what the same statement reads.
    /// - `"schema"`: `CREATE` / `ALTER` / `DROP` of a label, edge type, index
    ///   (of any kind) or constraint, a `Schema` procedure, a fork's schema.
    /// - `"dbms"`: `VACUUM`, `BACKUP`, `COPY` in either
    ///   direction, a `Dbms` procedure, creating a fork, loading Python code
    ///   into a session.
    ///
    /// Deleting is a `"write"` whose [`Resource::operations`] hold
    /// `"delete"`.
    pub verb: String,
}

/// Authorization resource under check.
///
/// `path` is the raw query text (retained for backward compatibility); the
/// structured fields are extracted from the parsed query so a policy can gate on
/// vertex labels, relationship types, touched properties, and operations rather
/// than string-matching the Cypher. Empty structured fields mean "none found" or
/// "not extracted" — a policy should treat empties conservatively.
#[derive(Clone, Debug, Default)]
pub struct Resource {
    /// Raw query text / resource identifier.
    pub path: String,
    /// Vertex labels the query touches: those its patterns name, those passed
    /// to a procedure that declares the argument names one
    /// ([`ArgNames`](crate::traits::procedure::ArgNames)), and those of an
    /// index or constraint it drops.
    ///
    /// A pattern with no label (`MATCH (n)`, the far end of `(:Doc)-->(x)`, a
    /// vertex on the way of a variable-length path) touches every label. The
    /// list then holds `"*"` and every label of the catalog, so a policy that
    /// lists what a principal may read refuses it, and so does one that lists
    /// what it may not. A label that is not declared in the schema is not in
    /// the catalog: a policy that bars one must also refuse `"*"`.
    ///
    /// A vertex with several labels is reached through any one of them: a
    /// policy that bars `Secret` does not see that a `Doc` is a `Secret` too.
    pub labels: Vec<String>,
    /// Relationship types the query touches, `"*"` and every known type for a
    /// relationship with no type. `DETACH DELETE` touches every type.
    pub rel_types: Vec<String>,
    /// Keys of the property maps written in patterns (`(n:Doc {t: 1})`). Not
    /// every property the query reads or writes: `n.t` is not listed, so this
    /// is no ground to deny access to a property.
    pub properties: Vec<String>,
    /// Operations the query performs (`"read"`, `"write"`, `"delete"`, …).
    pub operations: Vec<String>,
}

/// Authorization decision.
#[derive(Clone, Debug)]
pub enum Decision {
    /// Permit the action.
    Allow,
    /// Deny with reason.
    Deny {
        /// Human-readable reason.
        reason: String,
    },
}

/// Authorization failure (policy errored out, not "denied").
#[derive(Clone, Debug, thiserror::Error)]
#[error("authorization policy failure: {0}")]
pub struct AuthzError(pub String);

/// Authorization policy plugin.
///
/// A policy is asked once for every verb a statement needs, and the statement
/// runs only if every request is allowed by every policy: `COPY L TO 'f'`
/// asks for `"read"`, then `"dbms"`. Every request carries the whole
/// statement's [`Resource`]. A policy should deny a verb it does not know.
///
/// A procedure argument that names a label and is known only when the
/// statement runs (a parameter, a computed value) is asked about then, before
/// the procedure is invoked, with the path `CALL <procedure>`. Commits shown by
/// `Session::watch` are asked about one label at a time, as `"read"` at the
/// path `<watch>`.
///
/// Labels and relationship types are given as the statement writes them. Case
/// matters: `secret` is another label than `Secret`, and a rule for one says
/// nothing about the other.
///
/// A policy of the instance registry judges every session. One registered on a
/// session's own registry (`Session::plugin_registry`) judges that session, and
/// the forks opened from it, as well: both are asked and any refusal wins, so
/// it can restrict the session further but never allow more.
///
/// # Examples
///
/// ```
/// use uni_plugin::traits::connector::{
///     Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
/// };
///
/// /// Writers may read and write rows, but not change the schema.
/// struct Writers;
///
/// impl AuthzPolicy for Writers {
///     fn check(
///         &self,
///         principal: &Principal,
///         action: &Action,
///         _resource: &Resource,
///     ) -> Result<Decision, AuthzError> {
///         let writer = principal.groups.iter().any(|g| g == "writers");
///         Ok(match action.verb.as_str() {
///             "read" | "write" if writer => Decision::Allow,
///             verb => Decision::Deny {
///                 reason: format!("{} may not {verb}", principal.id),
///             },
///         })
///     }
/// }
/// ```
pub trait AuthzPolicy: Send + Sync {
    /// Check whether `principal` may perform `action` on `resource`.
    ///
    /// # Errors
    ///
    /// Returns [`AuthzError`] if the policy fails to evaluate (e.g.,
    /// external policy server unreachable).
    fn check(
        &self,
        principal: &Principal,
        action: &Action,
        resource: &Resource,
    ) -> Result<Decision, AuthzError>;
}
