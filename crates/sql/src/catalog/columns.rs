//! Column lists of the catalog tables that exist only so that a client's statement plans: the names
//! and kinds are those of PostgreSQL 17. Their rows are empty unless the catalog fills them.

use super::T::{self, *};

pub(super) const PG_AGGREGATE: &[(&str, T)] = &[
    ("aggfnoid", Text),
    ("aggkind", Char),
    ("aggnumdirectargs", Int2),
    ("aggtransfn", Text),
    ("aggfinalfn", Text),
    ("aggcombinefn", Text),
    ("aggserialfn", Text),
    ("aggdeserialfn", Text),
    ("aggmtransfn", Text),
    ("aggminvtransfn", Text),
    ("aggmfinalfn", Text),
    ("aggfinalextra", Bool),
    ("aggmfinalextra", Bool),
    ("aggfinalmodify", Char),
    ("aggmfinalmodify", Char),
    ("aggsortop", Oid),
    ("aggtranstype", Oid),
    ("aggtransspace", Int4),
    ("aggmtranstype", Oid),
    ("aggmtransspace", Int4),
    ("agginitval", Text),
    ("aggminitval", Text),
];

pub(super) const PG_AUTH_MEMBERS: &[(&str, T)] = &[
    ("oid", Oid),
    ("roleid", Oid),
    ("member", Oid),
    ("grantor", Oid),
    ("admin_option", Bool),
    ("inherit_option", Bool),
    ("set_option", Bool),
];

pub(super) const PG_AVAILABLE_EXTENSIONS: &[(&str, T)] = &[
    ("name", Text),
    ("default_version", Text),
    ("installed_version", Text),
    ("comment", Text),
];

pub(super) const PG_CONVERSION: &[(&str, T)] = &[
    ("oid", Oid),
    ("conname", Text),
    ("connamespace", Oid),
    ("conowner", Oid),
    ("conforencoding", Int4),
    ("contoencoding", Int4),
    ("conproc", Text),
    ("condefault", Bool),
];

pub(super) const PG_EVENT_TRIGGER: &[(&str, T)] = &[
    ("oid", Oid),
    ("evtname", Text),
    ("evtevent", Text),
    ("evtowner", Oid),
    ("evtfoid", Oid),
    ("evtenabled", Char),
    ("evttags", TextArr),
];

pub(super) const PG_EXTENSION: &[(&str, T)] = &[
    ("oid", Oid),
    ("extname", Text),
    ("extowner", Oid),
    ("extnamespace", Oid),
    ("extrelocatable", Bool),
    ("extversion", Text),
    ("extconfig", OidArr),
    ("extcondition", TextArr),
];

pub(super) const PG_FOREIGN_DATA_WRAPPER: &[(&str, T)] = &[
    ("oid", Oid),
    ("fdwname", Text),
    ("fdwowner", Oid),
    ("fdwhandler", Oid),
    ("fdwvalidator", Oid),
    ("fdwacl", TextArr),
    ("fdwoptions", TextArr),
];

pub(super) const PG_FOREIGN_SERVER: &[(&str, T)] = &[
    ("oid", Oid),
    ("srvname", Text),
    ("srvowner", Oid),
    ("srvfdw", Oid),
    ("srvtype", Text),
    ("srvversion", Text),
    ("srvacl", TextArr),
    ("srvoptions", TextArr),
];

pub(super) const PG_LANGUAGE: &[(&str, T)] = &[
    ("oid", Oid),
    ("lanname", Text),
    ("lanowner", Oid),
    ("lanispl", Bool),
    ("lanpltrusted", Bool),
    ("lanplcallfoid", Oid),
    ("laninline", Oid),
    ("lanvalidator", Oid),
    ("lanacl", TextArr),
];

pub(super) const PG_OPCLASS: &[(&str, T)] = &[
    ("oid", Oid),
    ("opcmethod", Oid),
    ("opcname", Text),
    ("opcnamespace", Oid),
    ("opcowner", Oid),
    ("opcfamily", Oid),
    ("opcintype", Oid),
    ("opcdefault", Bool),
    ("opckeytype", Oid),
];

pub(super) const PG_OPFAMILY: &[(&str, T)] = &[
    ("oid", Oid),
    ("opfmethod", Oid),
    ("opfname", Text),
    ("opfnamespace", Oid),
    ("opfowner", Oid),
];

pub(super) const PG_POLICIES: &[(&str, T)] = &[
    ("schemaname", Text),
    ("tablename", Text),
    ("policyname", Text),
    ("permissive", Text),
    ("roles", TextArr),
    ("cmd", Text),
    ("qual", Text),
    ("with_check", Text),
];

pub(super) const PG_PROC: &[(&str, T)] = &[
    ("oid", Oid),
    ("proname", Text),
    ("pronamespace", Oid),
    ("proowner", Oid),
    ("prolang", Oid),
    ("procost", F4),
    ("prorows", F4),
    ("provariadic", Oid),
    ("prosupport", Text),
    ("prokind", Char),
    ("prosecdef", Bool),
    ("proleakproof", Bool),
    ("proisstrict", Bool),
    ("proretset", Bool),
    ("provolatile", Char),
    ("proparallel", Char),
    ("pronargs", Int2),
    ("pronargdefaults", Int2),
    ("prorettype", Oid),
    ("proargtypes", OidArr),
    ("proallargtypes", OidArr),
    ("proargmodes", TextArr),
    ("proargnames", TextArr),
    ("proargdefaults", Text),
    ("protrftypes", OidArr),
    ("prosrc", Text),
    ("probin", Text),
    ("prosqlbody", Text),
    ("proconfig", TextArr),
    ("proacl", TextArr),
];

pub(super) const PG_REWRITE: &[(&str, T)] = &[
    ("oid", Oid),
    ("rulename", Text),
    ("ev_class", Oid),
    ("ev_type", Char),
    ("ev_enabled", Char),
    ("is_instead", Bool),
    ("ev_qual", Text),
    ("ev_action", Text),
];

pub(super) const PG_ROLES: &[(&str, T)] = &[
    ("rolname", Text),
    ("rolsuper", Bool),
    ("rolinherit", Bool),
    ("rolcreaterole", Bool),
    ("rolcreatedb", Bool),
    ("rolcanlogin", Bool),
    ("rolreplication", Bool),
    ("rolconnlimit", Int4),
    ("rolpassword", Text),
    ("rolvaliduntil", Tstz),
    ("rolbypassrls", Bool),
    ("rolconfig", TextArr),
    ("oid", Oid),
];

pub(super) const PG_SHDESCRIPTION: &[(&str, T)] =
    &[("objoid", Oid), ("classoid", Oid), ("description", Text)];

pub(super) const PG_SUBSCRIPTION: &[(&str, T)] = &[
    ("oid", Oid),
    ("subdbid", Oid),
    ("subskiplsn", Text),
    ("subname", Text),
    ("subowner", Oid),
    ("subenabled", Bool),
    ("subbinary", Bool),
    ("substream", Char),
    ("subtwophasestate", Char),
    ("subdisableonerr", Bool),
    ("subpasswordrequired", Bool),
    ("subrunasowner", Bool),
    ("subfailover", Bool),
    ("subconninfo", Text),
    ("subslotname", Text),
    ("subsynccommit", Text),
    ("subpublications", TextArr),
    ("suborigin", Text),
];

pub(super) const PG_TABLESPACE: &[(&str, T)] = &[
    ("oid", Oid),
    ("spcname", Text),
    ("spcowner", Oid),
    ("spcacl", TextArr),
    ("spcoptions", TextArr),
];

pub(super) const PG_TRIGGER: &[(&str, T)] = &[
    ("oid", Oid),
    ("tgrelid", Oid),
    ("tgparentid", Oid),
    ("tgname", Text),
    ("tgfoid", Oid),
    ("tgtype", Int2),
    ("tgenabled", Char),
    ("tgisinternal", Bool),
    ("tgconstrrelid", Oid),
    ("tgconstrindid", Oid),
    ("tgconstraint", Oid),
    ("tgdeferrable", Bool),
    ("tginitdeferred", Bool),
    ("tgnargs", Int2),
    ("tgattr", Int2Arr),
    ("tgargs", Text),
    ("tgqual", Text),
    ("tgoldtable", Text),
    ("tgnewtable", Text),
];
