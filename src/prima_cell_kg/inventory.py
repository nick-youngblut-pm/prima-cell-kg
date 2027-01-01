"""Read-only comparison of an untouched instance with the provisioning assumptions.

Run before any owner role or database exists. Report every difference at once.
A difference is a hold. Never repair a provider role or relax provision.py here.
"""

from dataclasses import dataclass
from typing import Any

from prima_cell_kg.provision import (
    _BOOTSTRAP,
    PROVIDER_ATTRIBUTES,
    PROVIDER_GRANTED,
    PROVIDER_GROUP,
    PROVIDER_MEMBERSHIPS,
    ROLE_ATTRIBUTES,
)
from prima_cell_kg.schema import Database

_CREATOR = "postgres"


@dataclass(frozen=True)
class Inventory:
    server_version: int
    self_grant: str | None
    self_grant_overrides: list[tuple[object, ...]]
    # Name, OID, then one flag per attribute
    roles: list[tuple[Any, ...]]
    # Role, member, grantor OID, ADMIN, SET, INHERIT
    memberships: list[tuple[Any, ...]]
    marker_dependencies: int
    # Database, owner, grantee, privilege
    databases: list[tuple[Any, ...]]


def _logins(config: dict[str, Any], workloads: list[str]) -> list[str]:
    return [config["administrator"], *workloads]


def observe(db: Database, config: dict[str, Any], workloads: list[str]) -> Inventory:
    """Collect catalog rows as the administrator, changing nothing."""
    logins = _logins(config, workloads)
    marker = config["iam_marker"]
    with db.transaction():
        db.execute("SET TRANSACTION READ ONLY")
        db.execute("SET LOCAL search_path = pg_catalog, pg_temp")
        setting = db.execute(
            "SELECT current_setting('createrole_self_grant', true)"
        ).fetchone()
        overrides = db.execute(
            """SELECT coalesce(r.rolname, 'all roles'), coalesce(d.datname, 'all databases'), item
               FROM pg_db_role_setting s CROSS JOIN unnest(s.setconfig) item
               LEFT JOIN pg_roles r ON r.oid=s.setrole
               LEFT JOIN pg_database d ON d.oid=s.setdatabase
               WHERE item LIKE 'createrole_self_grant=%' ORDER BY 1, 2, 3"""
        ).fetchall()
        roles = db.execute(
            """SELECT rolname, oid::bigint, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole,
                      rolreplication, rolbypassrls
               FROM pg_roles WHERE oid=%s OR rolname=ANY(%s) ORDER BY rolname""",
            (
                _BOOTSTRAP,
                [_CREATOR, PROVIDER_GROUP, marker, *config["roles"].values(), *logins],
            ),
        ).fetchall()
        memberships = db.execute(
            """WITH actors AS (SELECT oid FROM pg_roles WHERE rolname=ANY(%s))
               SELECT g.rolname, r.rolname, m.grantor::bigint, m.admin_option, m.set_option,
                      m.inherit_option
               FROM pg_auth_members m JOIN pg_roles g ON g.oid=m.roleid
               JOIN pg_roles r ON r.oid=m.member
               WHERE m.roleid IN (SELECT oid FROM actors) OR m.member IN (SELECT oid FROM actors)
                  OR m.grantor IN (SELECT oid FROM actors) OR r.rolname=ANY(%s)
               ORDER BY 1, 2, 3""",
            ([_CREATOR, PROVIDER_GROUP, marker, *logins], list(PROVIDER_GRANTED)),
        ).fetchall()
        dependencies = db.execute(
            """SELECT count(*) FROM pg_shdepend
               WHERE refclassid='pg_authid'::regclass
                 AND refobjid=(SELECT oid FROM pg_roles WHERE rolname=%s)
                 AND classid<>'pg_auth_members'::regclass""",
            (marker,),
        ).fetchone()
        databases = db.execute(
            """SELECT d.datname, pg_get_userbyid(d.datdba),
                      CASE a.grantee WHEN 0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee) END,
                      a.privilege_type
               FROM pg_database d
               LEFT JOIN LATERAL aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) a ON true
               WHERE d.datallowconn OR d.datname=ANY(%s) ORDER BY 1, 3, 4""",
            (list(config["databases"].values()),),
        ).fetchall()
    assert setting is not None and dependencies is not None
    return Inventory(
        db.info.server_version,
        None if setting[0] is None else str(setting[0]),
        overrides,
        roles,
        memberships,
        int(str(dependencies[0])),
        databases,
    )


def _membership(row: tuple[Any, ...]) -> str:
    role, member, grantor, *flags = row
    options = zip(("ADMIN", "SET", "INHERIT"), flags, strict=True)
    detail = ", ".join(f"{name} {value}" for name, value in options)
    return f"{role} to {member} by OID {grantor} ({detail})"


def discrepancies(
    seen: Inventory, config: dict[str, Any], workloads: list[str]
) -> list[str]:
    """List every violated assumption. An empty list approves nothing."""
    found = []
    if not config["allow_postgres_creator"]:
        found.append("Policy: the plan does not allow the built-in postgres creator")
    if seen.server_version // 10000 != 16:
        found.append(f"Server: expected PostgreSQL 16, found {seen.server_version}")
    if seen.self_grant != "":
        found.append(
            f"createrole_self_grant: expected empty, found {seen.self_grant!r}"
        )
    found += [
        f"createrole_self_grant override: {role}, {database}, {item}"
        for role, database, item in seen.self_grant_overrides
    ]

    marker, administrator = config["iam_marker"], config["administrator"]
    roles = {name: (oid, flags) for name, oid, *flags in seen.roles}
    bootstrap = [name for name, (oid, _) in roles.items() if oid == _BOOTSTRAP]
    if bootstrap in ([], [_CREATOR]) or not roles[bootstrap[0]][1][1]:
        found.append(
            f"Bootstrap: expected a superuser other than postgres, found {bootstrap}"
        )
    expected = {
        _CREATOR: {"LOGIN", "CREATEDB", "CREATEROLE"},
        PROVIDER_GROUP: PROVIDER_ATTRIBUTES,
        marker: set(),
        administrator: {"LOGIN"},
    }
    expected |= {name: {"LOGIN"} for name in workloads if name in roles}
    for name, wanted in expected.items():
        if name not in roles:
            found.append(f"Role {name}: missing")
            continue
        for attribute, value in zip(ROLE_ATTRIBUTES, roles[name][1], strict=True):
            if value != (attribute in wanted):
                found.append(
                    f"Role {name}: {attribute} is {value}, expected {not value}"
                )
    found += [
        f"Role {name}: owner role already exists"
        for name in config["roles"].values()
        if name in roles
    ]

    # Compare grantor and every flag. Our own logins never get ADMIN.
    members = set(PROVIDER_MEMBERSHIPS) | {
        (marker, login, _BOOTSTRAP, False, True, True)
        for login in _logins(config, workloads)
        if login == administrator or login in roles
    }
    actual = set(seen.memberships)
    found += [
        "Unexpected membership: " + _membership(x) for x in sorted(actual - members)
    ]
    found += ["Missing membership: " + _membership(x) for x in sorted(members - actual)]
    if seen.marker_dependencies:
        found.append(f"Role {marker}: {seen.marker_dependencies} object dependencies")

    planned, logins = config["databases"].values(), _logins(config, workloads)
    owners = {row[0]: row[1] for row in seen.databases}
    found += [
        f"Database {name}: already exists" for name in sorted(planned) if name in owners
    ]
    found += [
        f"Database {name}: owned by {owner}"
        for name, owner in owners.items()
        if owner in logins
    ]
    for name, owner, grantee, privilege in seen.databases:
        # The provider owns cloudsqladmin. The temporary maintenance grant to
        # the administrator is the only explicit login grant the plan allows.
        if name == "cloudsqladmin" or grantee == owner:
            continue
        if grantee in ("PUBLIC", marker, *logins) and (name, grantee, privilege) != (
            "postgres",
            administrator,
            "CONNECT",
        ):
            found.append(f"Database {name}: {privilege} granted to {grantee}")
    return found
