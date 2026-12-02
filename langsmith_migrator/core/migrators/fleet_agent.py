"""Fleet agent migration logic."""

from typing import Dict, List, Any, Iterable, Optional, Set, Tuple
from urllib.parse import urlparse, ParseResult
from uuid import UUID
import copy
import re

from .base import BaseMigrator
from ..api_client import NotFoundError

# LangSmith Cloud serves the built-in Fleet tool server (Slack, Gmail, ...) from
# this domain and its regional subdomains (aws., eu., apac., ...). The URL is
# specific to a deployment, so it must never be copied to another one.
_CLOUD_TOOL_SERVER_DOMAIN = "tools.langchain.com"

# Managed tools are served by the LangSmith API itself at
# ``<origin>/v1/managed-tools/servers/<server UUID or built-in slug>/mcp``.
# LangSmith Cloud rejects a binding whose origin is not its own, so these rows
# are rebased onto the destination's origin (mirrors ``managed_server_id`` in
# agent-builder-graphs).
_MANAGED_TOOLS_ROUTE = "/v1/managed-tools/servers/"
_MANAGED_SLUG_PATTERN = re.compile(r"[a-z0-9_-]+")

# A tool server identified by (lowercased host, path prefix without trailing /).
ToolServer = Tuple[str, str]


def _parse_url(url: Any) -> Optional[ParseResult]:
    """Parse a URL, tolerating a missing scheme. None if it has no host."""
    if not isinstance(url, str) or not url.strip():
        return None
    url = url.strip()
    try:
        parsed = urlparse(url)
        if not parsed.hostname and not parsed.scheme and not url.startswith("/"):
            parsed = urlparse("//" + url)
    except ValueError:
        return None
    return parsed if parsed.hostname else None


def _tool_server(url: Any) -> Optional[ToolServer]:
    """The (host, path prefix) a tool server URL identifies, or None."""
    parsed = _parse_url(url)
    if not parsed:
        return None
    return (parsed.hostname or "").lower(), parsed.path.rstrip("/")


def _managed_server_id(url: Any) -> Optional[str]:
    """The server UUID or built-in slug of a managed tools URL, else None."""
    parsed = _parse_url(url)
    path = parsed.path if parsed else (url if isinstance(url, str) else "")
    _, route, rest = path.rpartition(_MANAGED_TOOLS_ROUTE)
    if not route or not rest.endswith("/mcp"):
        return None
    raw_id = rest[: -len("/mcp")]
    try:
        server_id = UUID(raw_id)
    except ValueError:
        return raw_id if _MANAGED_SLUG_PATTERN.fullmatch(raw_id) else None
    return str(server_id)


class FleetAgentMigrator(BaseMigrator):
    """Handles migration of Fleet agents with cross-reference remapping."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        # Built-in tool servers seen across all source agents' tools_url, so an
        # agent without its own tools_url still has those rows recognized.
        self._source_tool_servers: Set[ToolServer] = set()

    def collect_source_tool_servers(
        self, agents: Iterable[Dict[str, Any]]
    ) -> Set[ToolServer]:
        """Record the built-in tool server of every source agent.

        Call this with all agents to migrate before creating any of them. Uses
        the summary's ``options`` when present, else fetches the agent detail.
        """
        for agent in agents:
            if not isinstance(agent, dict):
                continue
            options = agent.get("options")
            if options is None and agent.get("id"):
                try:
                    options = self.get_agent(agent["id"]).get("options")
                except Exception as e:
                    self.log(
                        f"Could not read tool server of agent "
                        f"'{agent.get('name', agent['id'])}': {e}",
                        "warning",
                    )
                    continue
            if isinstance(options, dict):
                server = _tool_server(options.get("tools_url"))
                if server:
                    self._source_tool_servers.add(server)
        return set(self._source_tool_servers)

    def list_agents(
        self,
        *,
        audiences: Iterable[str] = ("user", "tenant"),
        select: Optional[set] = None,
    ) -> List[Dict[str, Any]]:
        """List agent summaries from the source workspace.

        The Fleet API splits agent listing into two audiences: ``user``
        (owned + directly-shared, the default) and ``tenant``
        (workspace-shared). There is no single call that returns both,
        so we issue both and merge with dedup by agent ID.

        Args:
            audiences: Which Fleet audiences to query. Defaults to both
                (``user`` and ``tenant``). Pass ``("user",)`` to restrict to
                agents owned by or directly shared with the authenticated
                user ("owned-only").
            select: If provided, keep only agents whose ``id`` or ``name``
                is in this set. Selectors that match nothing are logged as a
                warning so typos surface instead of silently migrating
                nothing.
        """
        agents: List[Dict[str, Any]] = []
        seen_ids: set = set()

        for audience in audiences:
            try:
                for agent in self.source.get_cursor_paginated(
                    "/v1/fleet/agents", params={"audience": audience}
                ):
                    if isinstance(agent, dict):
                        agent_id = agent.get("id")
                        if agent_id and agent_id in seen_ids:
                            continue
                        if agent_id:
                            seen_ids.add(agent_id)
                        agents.append(agent)
            except NotFoundError:
                self.log("Fleet agents endpoint not found", "warning")
            except Exception as e:
                self.log(f"Failed to list Fleet agents (audience={audience}): {e}", "warning")

        if select:
            agents = self._filter_selected(agents, select)

        return agents

    def _filter_selected(
        self, agents: List[Dict[str, Any]], select: set
    ) -> List[Dict[str, Any]]:
        """Keep only agents whose id or name is in ``select``.

        Warns about any selector value that matched no source agent, which
        makes name typos visible rather than silently migrating nothing.
        """
        selected: List[Dict[str, Any]] = []
        matched: set = set()
        for agent in agents:
            agent_id = agent.get("id")
            name = agent.get("name")
            if agent_id in select or name in select:
                selected.append(agent)
                if agent_id in select:
                    matched.add(agent_id)
                if name in select:
                    matched.add(name)

        unmatched = set(select) - matched
        if unmatched:
            self.log(
                "No source agent matched selector(s): "
                + ", ".join(sorted(unmatched)),
                "warning",
            )

        return selected

    def list_dest_models(self) -> List[str]:
        """List available model IDs on the destination instance."""
        try:
            resp = self.dest.get("/v1/fleet/models")
            if isinstance(resp, dict):
                items = resp.get("items", [])
                return [m.get("id", "") for m in items if isinstance(m, dict)]
            elif isinstance(resp, list):
                return [m.get("id", "") for m in resp if isinstance(m, dict)]
        except Exception as e:
            self.log(f"Failed to list destination models: {e}", "warning")
        return []

    def get_agent(self, agent_id: str) -> Dict[str, Any]:
        """Get full agent detail with files and system prompt."""
        return self.source.get(f"/v1/fleet/agents/{agent_id}")

    def find_existing_agent(self, name: str) -> Optional[str]:
        """Check if an agent with the same name exists in destination.

        Searches both user and tenant audiences on the destination.
        """
        agent = self.dest_index(
            "_dest_agents",
            "/v1/fleet/agents",
            "name",
            error_label="agent",
            audiences=("user", "tenant"),
        ).get(name)
        return agent.get("id") if agent else None

    def create_agent(
        self,
        agent: Dict[str, Any],
        id_mappings: Dict[str, Dict[str, str]],
        skip_skills: bool = False,
        dest_model_ids: Optional[List[str]] = None,
        dest_user_ids: Optional[set] = None,
    ) -> str:
        """Create or update an agent in the destination workspace.

        Args:
            agent: Full agent record from source (must include files/system_prompt).
            id_mappings: Dictionary of ID mappings from prior migration phases.
                Expected keys: "fleet_skills", "fleet_sandbox_policies",
                "fleet_auth_providers".
            skip_skills: If True, strip skill file entries from the agent payload.
            dest_model_ids: Available model IDs on the destination. If provided,
                the agent's model is validated and stripped if not recognized.
            dest_user_ids: Set of ls_user_id values that exist on the destination
                workspace. If provided, shared_users are filtered to keep only
                valid users. If None, shared_users are stripped entirely.

        Returns the destination agent ID.
        """
        name = agent.get("name", "")
        existing_id = self.find_existing_agent(name)

        if existing_id:
            self.log(f"Agent '{name}' already exists, skipping", "warning")
            return existing_id

        if self.config.migration.dry_run:
            self.log(f"[DRY RUN] Would create agent: {name}")
            return f"dry-run-{agent.get('id', name)}"

        payload = self._build_create_payload(
            agent, id_mappings, skip_skills, dest_model_ids, dest_user_ids
        )

        response = self.dest.post("/v1/fleet/agents", payload)

        if not isinstance(response, dict):
            from ..api_client import APIError
            raise APIError(
                f"Invalid response creating agent: expected dict, got {type(response)}"
            )
        if "id" not in response:
            from ..api_client import APIError
            raise APIError(
                f"Invalid response creating agent: missing 'id'. Response: {response}"
            )

        self.register_dest_item("_dest_agents", name, response)
        return response["id"]

    def _build_create_payload(
        self,
        agent: Dict[str, Any],
        id_mappings: Dict[str, Dict[str, str]],
        skip_skills: bool,
        dest_model_ids: Optional[List[str]] = None,
        dest_user_ids: Optional[set] = None,
    ) -> Dict[str, Any]:
        """Build the POST /fleet/agents payload with remapped references."""
        payload: Dict[str, Any] = {
            "name": agent.get("name", ""),
        }

        description = agent.get("description")
        if description:
            payload["description"] = description

        system_prompt = agent.get("system_prompt")
        if system_prompt:
            payload["system_prompt"] = system_prompt

        permissions = agent.get("permissions")
        if permissions:
            payload["permissions"] = self._remap_permissions(permissions, dest_user_ids)

        model = agent.get("model")
        if model:
            if dest_model_ids is not None:
                model_id = model.get("id", "") if isinstance(model, dict) else str(model)
                if model_id and model_id not in dest_model_ids:
                    replacement = self._find_replacement_model(model_id, dest_model_ids)
                    if replacement:
                        self.log(
                            f"Model '{model_id}' not available on destination, "
                            f"substituting '{replacement}'.",
                            "warning",
                        )
                        payload["model"] = {"id": replacement}
                    else:
                        self.log(
                            f"Model '{model_id}' not available on destination, "
                            f"using first available model '{dest_model_ids[0]}'.",
                            "warning",
                        )
                        payload["model"] = {"id": dest_model_ids[0]}
                else:
                    payload["model"] = model
            else:
                payload["model"] = model
        elif dest_model_ids:
            payload["model"] = {"id": dest_model_ids[0]}

        backend = agent.get("backend")
        if backend:
            payload["backend"] = self._remap_backend(backend, id_mappings)

        display = agent.get("display")
        if display:
            payload["display"] = display

        options = agent.get("options")
        if options:
            remapped_options = self._remap_options(options, id_mappings)
            if remapped_options:
                payload["options"] = remapped_options

        # Custom MCP server URLs are stable external identities: registering
        # the same URL on the destination makes the copied tool config valid.
        # Two kinds of URL belong to the source deployment instead:
        # - the built-in Fleet tool server: cleared, so the row resolves to
        #   the destination's own tool server;
        # - managed tools on the LangSmith API: rebased onto the destination's
        #   origin, with workspace MCP server UUIDs remapped.
        builtin_servers = self._source_builtin_tool_servers(agent)
        stats = {"cleared": 0, "managed": 0, "unmapped": set()}

        tools = agent.get("tools")
        if tools:
            payload["tools"] = self._rewrite_tool_urls(
                tools, builtin_servers, id_mappings, stats
            )

        subagents = agent.get("subagents")
        if subagents:
            payload["subagents"] = self._rewrite_tool_urls(
                subagents, builtin_servers, id_mappings, stats
            )

        if stats["cleared"]:
            self.log(
                f"Agent '{payload['name']}': cleared the source tool server URL "
                f"on {stats['cleared']} built-in tool(s) so they load from the "
                f"destination's tool server.",
                "warning",
            )
        if stats["managed"]:
            self.log(
                f"Agent '{payload['name']}': pointed {stats['managed']} managed "
                f"tool(s) at the destination's LangSmith origin.",
                "warning",
            )
        if stats["unmapped"]:
            self.log(
                f"Agent '{payload['name']}': managed tools reference MCP "
                f"server(s) not migrated to the destination: "
                f"{', '.join(sorted(stats['unmapped']))}. Those tools will not "
                f"load until the server exists on the destination.",
                "warning",
            )

        files = agent.get("files")
        if files:
            payload["files"] = self._remap_files(
                files, id_mappings, skip_skills
            )

        return payload

    def _remap_files(
        self,
        files: Dict[str, Any],
        id_mappings: Dict[str, Dict[str, str]],
        skip_skills: bool,
    ) -> Dict[str, Any]:
        """Remap skill repo handles in file entries, or strip them if skipped."""
        remapped = {}
        skill_map = id_mappings.get("fleet_skills", {})

        for path, entry in files.items():
            if not isinstance(entry, dict):
                remapped[path] = entry
                continue

            entry_type = entry.get("type", "file")
            if entry_type == "skill" and path.startswith("skills/"):
                if skip_skills:
                    self.log(
                        f"Stripping skill reference '{path}' (skills skipped)",
                        "warning",
                    )
                    continue
                repo_handle = entry.get("repo_handle", "")
                dest_handle = skill_map.get(repo_handle, repo_handle)
                new_entry = copy.deepcopy(entry)
                new_entry["repo_handle"] = dest_handle
                remapped[path] = new_entry
            else:
                remapped[path] = copy.deepcopy(entry)

        return remapped

    def _remap_backend(
        self,
        backend: Dict[str, Any],
        id_mappings: Dict[str, Dict[str, str]],
    ) -> Dict[str, Any]:
        """Remap sandbox policy IDs in backend config."""
        remapped = copy.deepcopy(backend)
        sandbox = remapped.get("sandbox_config")
        if not isinstance(sandbox, dict):
            return remapped

        policy_ids = sandbox.get("policy_ids")
        if not policy_ids:
            return remapped

        policy_map = id_mappings.get("fleet_sandbox_policies", {})
        sandbox["policy_ids"] = [
            policy_map.get(pid, pid) for pid in policy_ids
        ]
        return remapped

    def _remap_options(
        self,
        options: Dict[str, Any],
        id_mappings: Dict[str, Dict[str, str]],
    ) -> Dict[str, Any]:
        """Remap auth provider IDs and drop deployment-specific options.

        ``tools_url`` is the source deployment's built-in tool server. Fleet
        only falls back to the destination's own tool server when it is empty,
        so it is never copied.
        """
        remapped = copy.deepcopy(options)
        remapped.pop("tools_url", None)

        slack_provider_id = remapped.get("slack_oauth_provider_id")
        if slack_provider_id:
            provider_map = id_mappings.get("fleet_auth_providers", {})
            mapped = provider_map.get(slack_provider_id)
            if mapped:
                remapped["slack_oauth_provider_id"] = mapped

        return remapped

    def _source_builtin_tool_servers(self, agent: Dict[str, Any]) -> Set[ToolServer]:
        """Source built-in tool servers: all agents seen so far plus this one."""
        servers = set(self._source_tool_servers)
        options = agent.get("options")
        if isinstance(options, dict):
            server = _tool_server(options.get("tools_url"))
            if server:
                servers.add(server)
        return servers

    @staticmethod
    def _is_builtin_tool_url(url: Any, builtin_servers: Set[ToolServer]) -> bool:
        """Whether a URL is on the source's built-in tool server.

        Cloud tool servers match by domain. A self-hosted ``tools_url`` matches
        on host *and* path prefix, so other services on the same host (custom
        MCP servers, the LangSmith API) are not mistaken for it.
        """
        parsed = _parse_url(url)
        if not parsed:
            return False
        host = (parsed.hostname or "").lower()
        if host == _CLOUD_TOOL_SERVER_DOMAIN or host.endswith(
            "." + _CLOUD_TOOL_SERVER_DOMAIN
        ):
            return True
        path = parsed.path.rstrip("/")
        for server_host, prefix in builtin_servers:
            if host == server_host and (
                not prefix or path == prefix or path.startswith(prefix + "/")
            ):
                return True
        return False

    def _dest_origin(self) -> Optional[str]:
        """scheme://host of the destination LangSmith API, if known."""
        parsed = _parse_url(getattr(self.dest, "base_url", None))
        if not parsed or parsed.scheme not in ("http", "https"):
            return None
        return f"{parsed.scheme}://{parsed.netloc}"

    def _rewrite_managed_tool_url(
        self,
        url: str,
        id_mappings: Dict[str, Dict[str, str]],
        stats: Dict[str, Any],
    ) -> Optional[str]:
        """Rebase a managed tools URL onto the destination, or None if not one.

        The URL is rebuilt in canonical form from the destination origin and the
        validated server id, never from the source's path.
        """
        server_id = _managed_server_id(url)
        if server_id is None:
            return None
        origin = self._dest_origin()
        if not origin:
            return None
        try:
            UUID(server_id)
            is_uuid = True
        except ValueError:
            is_uuid = False
        if is_uuid:
            mapped = id_mappings.get("fleet_mcp_servers", {}).get(server_id)
            if mapped:
                server_id = mapped
            else:
                stats["unmapped"].add(server_id)
        return f"{origin}{_MANAGED_TOOLS_ROUTE}{server_id}/mcp"

    def _rewrite_tool_urls(
        self,
        node: Any,
        builtin_servers: Set[ToolServer],
        id_mappings: Dict[str, Dict[str, str]],
        stats: Dict[str, Any],
    ) -> Any:
        """Copy a tools/subagents config with deployment-specific URLs fixed.

        Managed tool rows are rebased onto the destination. Built-in tool
        server rows get an empty ``mcp_server_url``, which resolves to the
        deployment's default tool server at run time. Counts go in ``stats``.
        """
        copied = copy.deepcopy(node)
        stack = [copied]
        while stack:
            current = stack.pop()
            if isinstance(current, dict):
                url = current.get("mcp_server_url")
                if isinstance(url, str) and url:
                    managed = self._rewrite_managed_tool_url(url, id_mappings, stats)
                    if managed is not None:
                        if managed != url:
                            current["mcp_server_url"] = managed
                            stats["managed"] += 1
                    elif self._is_builtin_tool_url(url, builtin_servers):
                        current["mcp_server_url"] = ""
                        stats["cleared"] += 1
                stack.extend(current.values())
            elif isinstance(current, list):
                stack.extend(current)
        return copied

    def _remap_permissions(
        self,
        permissions: Dict[str, Any],
        dest_user_ids: Optional[set] = None,
    ) -> Dict[str, Any]:
        """Remap permissions for migration.

        Filters ``shared_users`` to keep only user IDs that exist on the
        destination workspace. If ``dest_user_ids`` is None (destination
        members couldn't be fetched), all shared_users are stripped as a
        safety measure. Preserves ``identity``, ``visibility``, and
        ``tenant_access_level``.
        """
        remapped = copy.deepcopy(permissions)

        if "shared_users" not in remapped:
            return remapped

        shared = remapped["shared_users"]
        if not shared or not isinstance(shared, dict):
            return remapped

        if dest_user_ids is None:
            total = sum(
                len(v) for v in shared.values()
                if isinstance(v, list)
            )
            if total > 0:
                self.log(
                    f"Stripping shared_users ({total} user IDs) from agent "
                    f"permissions, could not verify destination users. "
                    f"Re-share manually after migration.",
                    "warning",
                )
            del remapped["shared_users"]
            return remapped

        filtered: Dict[str, Any] = {}
        stripped_count = 0
        for level, user_ids in shared.items():
            if not isinstance(user_ids, list):
                filtered[level] = user_ids
                continue
            kept = [uid for uid in user_ids if uid in dest_user_ids]
            stripped_count += len(user_ids) - len(kept)
            if kept:
                filtered[level] = kept

        if stripped_count > 0:
            self.log(
                f"Filtered shared_users: removed {stripped_count} user ID(s) "
                f"not found on destination workspace.",
                "warning",
            )

        if filtered:
            remapped["shared_users"] = filtered
        else:
            del remapped["shared_users"]

        return remapped

    @staticmethod
    def _find_replacement_model(
        source_model_id: str, dest_model_ids: List[str]
    ) -> Optional[str]:
        """Find a replacement model from the destination catalog.

        Tries to match by provider prefix first (e.g. 'anthropic:' -> any
        anthropic model on the destination), then falls back to None.
        """
        if not dest_model_ids:
            return None

        source_prefix = source_model_id.split(":")[0] if ":" in source_model_id else ""

        if source_prefix:
            for dest_id in dest_model_ids:
                if dest_id.startswith(source_prefix + ":"):
                    return dest_id

        return None
