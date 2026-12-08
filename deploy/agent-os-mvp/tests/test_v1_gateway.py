"""Offline tests for the employee /v1 cloud-session gateway, ModelPool, and AgentFactory routing."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from types import SimpleNamespace

from agno.agent import Agent, AgentFactory
from agno.db.in_memory import InMemoryDb
from agno.factory import RequestContext
from agno.registry import Registry
from fastapi.testclient import TestClient
from pydantic import BaseModel

RUNTIME_DIR = Path(__file__).resolve().parents[1] / "runtime"
if str(RUNTIME_DIR) not in sys.path:
    sys.path.insert(0, str(RUNTIME_DIR))

from model_pool import ModelPool  # noqa: E402
from v1_gateway import create_v1_app  # noqa: E402


class _FakeAgent:
    def __init__(self, agent_id: str, name: str, description: str) -> None:
        self.id = agent_id
        self.name = name
        self.description = description
        self.prompts: list[tuple[str, str | None]] = []

    async def arun(self, prompt: str, *, session_id: str | None = None, **kwargs):
        self.prompts.append((prompt, session_id))

        async def _gen():
            yield SimpleNamespace(event="RunStarted")
            await asyncio.sleep(0.01)
            yield SimpleNamespace(event="ToolCallStarted")
            await asyncio.sleep(0.01)
            yield SimpleNamespace(event="RunContent", content="计算结果：")
            yield SimpleNamespace(event="RunContent", content="(0.1+0.2)*10 = 3")
            yield SimpleNamespace(event="RunCompleted", content="计算结果：(0.1+0.2)*10 = 3")

        return _gen()


def test_model_pool_reuses_instances_and_registers_in_agno_registry() -> None:
    pool = ModelPool.from_config({
        "base_url": "http://127.0.0.1:8080/v1",
        "api_key": "synthetic-key",
        "model": "glm-5.3",
    })
    assert [m["id"] for m in pool.catalog()] == [
        "glm-5.4",
        "glm-5.3",
        "glm-5.3-flash",
        "glm-5.3-flashx",
    ]
    assert pool.get("glm-5.4", "max") is pool.get("glm-5.4", "max")
    assert pool.get("glm-5.4", "max").reasoning_effort == "max"
    assert pool.get("glm-5.3", "low").reasoning_effort == "low"

    reg = Registry(name="test-registry", models=pool.base_models())
    assert len(reg.models) == 4
    assert reg.get_model("glm-5.4") is not None


def test_v1_gateway_full_lifecycle_and_runtime_policy(tmp_path: Path) -> None:
    fake_calc = _FakeAgent("calculator-agent", "计算器", "十进制四则表达式计算")
    fake_http = _FakeAgent("http-info-agent", "HTTP 查询（地震目录）", "地震查询")
    app = create_v1_app(
        agents=[fake_calc, fake_http],
        employee_token="test-token-123",
        data_dir=tmp_path,
        employee_id="mvp-jax",
        display_name="Jax",
    )
    headers = {"Authorization": "Bearer test-token-123"}

    with TestClient(app) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/agents").status_code == 404
        assert client.get("/v1/skills").status_code == 401

        me = client.get("/v1/me", headers=headers)
        assert me.status_code == 200
        me_body = me.json()
        assert me_body["employee_id"] == "mvp-jax"
        assert me_body["display_name"] == "Jax"
        assert me_body["auth_source"] == "legacy_static"
        assert me_body["username"] is None
        assert me_body["dept_name"] is None

        skills_res = client.get("/v1/skills", headers=headers)
        assert skills_res.status_code == 200
        skills = skills_res.json()["skills"]
        assert [s["id"] for s in skills] == ["calculator-agent", "http-info-agent"]
        assert skills[0]["input_schema"]["required"] == ["expression"]
        runtime = skills[0]["runtime"]
        assert runtime["model"]["mode"] == "allowlist"
        assert runtime["model"]["default"] == "glm-5.3"
        assert [m["id"] for m in runtime["model"]["allowed"]] == [
            "glm-5.4",
            "glm-5.3",
            "glm-5.3-flash",
            "glm-5.3-flashx",
        ]
        assert runtime["reasoning"] == {
            "mode": "selectable",
            "default": "low",
            "allowed": ["low", "high", "max"],
            "expose": False,
        }

        conv_res = client.post(
            "/v1/conversations",
            headers=headers,
            json={"skill_id": "calculator-agent"},
        )
        assert conv_res.status_code == 201
        conv_id = conv_res.json()["id"]

        # Disallowed model_id -> 422 invalid_input with field=model_id
        bad_model = client.post(
            f"/v1/conversations/{conv_id}/turns",
            headers=headers,
            json={
                "message": "算一下",
                "inputs": {"expression": "1+1"},
                "attachment_ids": [],
                "model_id": "unauthorized-model",
            },
        )
        assert bad_model.status_code == 422
        assert bad_model.json()["error"]["field"] == "model_id"

        # Disallowed reasoning_effort -> 422 invalid_input with field=reasoning_effort
        bad_effort = client.post(
            f"/v1/conversations/{conv_id}/turns",
            headers=headers,
            json={
                "message": "算一下",
                "inputs": {"expression": "1+1"},
                "attachment_ids": [],
                "reasoning_effort": "ultra",
            },
        )
        assert bad_effort.status_code == 422
        assert bad_effort.json()["error"]["field"] == "reasoning_effort"

        # Round 1 missing mandatory expression -> 422 invalid_input with field=expression
        bad_turn = client.post(
            f"/v1/conversations/{conv_id}/turns",
            headers=headers,
            json={"message": "算一下", "inputs": {}, "attachment_ids": []},
        )
        assert bad_turn.status_code == 422
        assert bad_turn.json()["error"]["field"] == "expression"

        # Round 1 valid with explicit model_id + reasoning_effort + Idempotency-Key replay
        idem_headers = {**headers, "Idempotency-Key": "idem-round-1"}
        turn_payload = {
            "message": "只给结果",
            "inputs": {"expression": "(0.1+0.2)*10"},
            "attachment_ids": [],
            "model_id": "glm-5.4",
            "reasoning_effort": "max",
        }
        turn_res = client.post(
            f"/v1/conversations/{conv_id}/turns",
            headers=idem_headers,
            json=turn_payload,
        )
        assert turn_res.status_code == 202
        turn_data = turn_res.json()
        turn_id = turn_data["id"]
        assert turn_data["model_id"] == "glm-5.4"
        assert turn_data["reasoning_effort"] == "max"

        replay_res = client.post(
            f"/v1/conversations/{conv_id}/turns",
            headers=idem_headers,
            json=turn_payload,
        )
        assert replay_res.status_code == 200
        assert replay_res.json()["id"] == turn_id

        # Follow SSE until terminal
        sse_text = ""
        with client.stream("GET", f"/v1/turns/{turn_id}/events", headers=headers) as stream:
            assert stream.status_code == 200
            for chunk in stream.iter_text():
                sse_text += chunk
        assert "event: stage" in sse_text
        assert "event: delta" in sse_text
        assert "(0.1+0.2)*10 = 3" in sse_text
        assert "event: terminal" in sse_text

        # Round 2 follow-up switches model & effort within the same session
        round2 = client.post(
            f"/v1/conversations/{conv_id}/turns",
            headers={**headers, "Idempotency-Key": "idem-round-2"},
            json={
                "message": "把结果乘以 2",
                "inputs": {},
                "attachment_ids": [],
                "model_id": "glm-5.3-flash",
                "reasoning_effort": "high",
            },
        )
        assert round2.status_code == 202
        round2_id = round2.json()["id"]
        with client.stream("GET", f"/v1/turns/{round2_id}/events", headers=headers) as stream:
            list(stream.iter_text())

        detail = client.get(f"/v1/conversations/{conv_id}", headers=headers)
        assert detail.status_code == 200
        turns = detail.json()["turns"]
        assert len(turns) == 2
        assert turns[0]["model_id"] == "glm-5.4"
        assert turns[0]["reasoning_effort"] == "max"
        assert turns[1]["model_id"] == "glm-5.3-flash"
        assert turns[1]["reasoning_effort"] == "high"
        assert turns[0]["answer"] == "计算结果：(0.1+0.2)*10 = 3"
        assert fake_calc.prompts[0][1] == conv_id
        assert fake_calc.prompts[1][1] == conv_id

    app.state.v1_store.close()


def test_locked_skill_and_agent_factory_resolution(tmp_path: Path) -> None:
    resolved_calls: list[tuple[str, str, str]] = []

    class _RuntimeInput(BaseModel):
        model_id: str = "glm-5.3"
        reasoning_effort: str = "low"

    pool = ModelPool.from_config({
        "base_url": "http://127.0.0.1:8080/v1",
        "api_key": "synthetic-key",
        "model": "glm-5.3",
    })

    def _build(ctx: RequestContext) -> Agent:
        cfg = ctx.input
        resolved_calls.append((
            cfg.model_id,
            cfg.reasoning_effort,
            str(ctx.trusted.claims.get("employee_id")),
        ))
        agent = Agent(
            id="locked-policy-skill",
            name="锁定策略技能",
            model=pool.get(cfg.model_id, cfg.reasoning_effort),
            telemetry=False,
        )

        async def _fake_arun(prompt: str, **kwargs):
            async def _gen():
                yield SimpleNamespace(event="RunContent", content="ok")
                yield SimpleNamespace(event="RunCompleted", content="ok")

            return _gen()

        agent.arun = _fake_arun  # type: ignore[method-assign]
        return agent

    factory = AgentFactory(
        id="locked-policy-skill",
        name="锁定策略技能",
        db=InMemoryDb(),
        factory=_build,
        input_schema=_RuntimeInput,
    )

    def _resolver(a):
        return {
            "id": a.id,
            "version": "1.0.0",
            "name": a.name,
            "description": "仅允许默认模型与低思考深度",
            "category": "客服",
            "egress": "display_only",
            "input_schema": {"type": "object", "required": [], "properties": {}},
            "attachments": None,
            "runtime": {
                "model": {
                    "mode": "locked",
                    "default": "glm-5.3",
                    "allowed": [
                        {"id": "glm-5.3", "label": "glm-5.3", "reasoning_efforts": ["low", "high", "max"]}
                    ],
                },
                "reasoning": {
                    "mode": "locked",
                    "default": "low",
                    "allowed": ["low"],
                    "expose": False,
                },
            },
        }

    app = create_v1_app(
        agents=[factory],
        employee_token="tok",
        data_dir=tmp_path,
        employee_id="emp-locked",
        display_name="Tester",
        skill_metadata_resolver=_resolver,
    )
    headers = {"Authorization": "Bearer tok"}
    with TestClient(app) as client:
        conv_id = client.post(
            "/v1/conversations", headers=headers, json={"skill_id": "locked-policy-skill"}
        ).json()["id"]

        # Locked model rejects override
        res_bad_model = client.post(
            f"/v1/conversations/{conv_id}/turns",
            headers=headers,
            json={"message": "hi", "inputs": {}, "attachment_ids": [], "model_id": "glm-5.4"},
        )
        assert res_bad_model.status_code == 422
        assert res_bad_model.json()["error"]["field"] == "model_id"

        # Locked reasoning rejects override
        res_bad_effort = client.post(
            f"/v1/conversations/{conv_id}/turns",
            headers=headers,
            json={"message": "hi", "inputs": {}, "attachment_ids": [], "reasoning_effort": "max"},
        )
        assert res_bad_effort.status_code == 422
        assert res_bad_effort.json()["error"]["field"] == "reasoning_effort"

        # Default resolves cleanly via Agno AgentFactory with TrustedContext
        res_ok = client.post(
            f"/v1/conversations/{conv_id}/turns",
            headers=headers,
            json={"message": "hi", "inputs": {}, "attachment_ids": []},
        )
        assert res_ok.status_code == 202
        tid = res_ok.json()["id"]
        with client.stream("GET", f"/v1/turns/{tid}/events", headers=headers) as stream:
            list(stream.iter_text())

        assert resolved_calls == [("glm-5.3", "low", "emp-locked")]

    app.state.v1_store.close()


def test_skill_loader_instruction_and_python_skills(tmp_path: Path) -> None:
    from skill_loader import SkillLoadError, load_published_skills

    published_root = tmp_path / "published"
    pool = ModelPool.from_config({
        "base_url": "http://127.0.0.1:8080/v1",
        "api_key": "synthetic-key",
        "model": "glm-5.3",
    })

    # 1. Instruction skill with current -> releases/1.0.0/weekly-digest, attachments, locked reasoning
    inst_rel = published_root / "weekly-digest" / "releases" / "1.0.0" / "weekly-digest"
    (inst_rel / "schemas").mkdir(parents=True)
    (inst_rel / "references").mkdir(parents=True)
    (inst_rel / "SKILL.md").write_text(
        "---\nname: weekly-digest\ndescription: digest\n---\n\n# Weekly Digest\nSummarize concisely.\n",
        encoding="utf-8",
    )
    (inst_rel / "references" / "rubric.md").write_text("# Rubric\nUse bullets.\n", encoding="utf-8")
    (inst_rel / "schemas" / "input.schema.json").write_text(
        json.dumps({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "required": ["topic"],
            "properties": {"topic": {"type": "string", "title": "主题", "minLength": 1}},
        }),
        encoding="utf-8",
    )
    (inst_rel / "schemas" / "output.schema.json").write_text(
        json.dumps({"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object"}),
        encoding="utf-8",
    )
    (inst_rel / "skill.json").write_text(
        json.dumps({
            "schemaVersion": 1,
            "id": "weekly-digest",
            "title": "周报摘要",
            "description": "汇总输入内容",
            "version": "1.0.0",
            "owner": "platform-team",
            "status": "ready",
            "entrypoint": "SKILL.md",
            "execution": {"kind": "instruction"},
            "inputSchema": "schemas/input.schema.json",
            "resources": ["references/rubric.md"],
            "secretRefs": [],
            "interface": {
                "category": "市场",
                "attachments": {"accept": [".pdf", ".csv"], "maxBytes": 4096, "maxCount": 3},
                "producesArtifacts": False,
            },
            "security": {"egress": "display_only", "visibility": "all_employees"},
        }),
        encoding="utf-8",
    )
    (published_root / "weekly-digest" / "current").symlink_to("releases/1.0.0/weekly-digest")

    # 2. Python sandbox skill with injected secretRef (pure Skill: no model/runtime fields)
    py_rel = published_root / "unit-converter" / "releases" / "1.2.0" / "unit-converter"
    (py_rel / "schemas").mkdir(parents=True)
    (py_rel / "scripts").mkdir(parents=True)
    (py_rel / "SKILL.md").write_text(
        "---\nname: unit-converter\ndescription: convert\n---\n\nCall tool.\n",
        encoding="utf-8",
    )
    (py_rel / "schemas" / "input.schema.json").write_text(
        json.dumps({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "required": ["grams"],
            "properties": {"grams": {"type": "number", "minimum": 0}},
        }),
        encoding="utf-8",
    )
    (py_rel / "scripts" / "requirements.txt").write_text("# stdlib only\n", encoding="utf-8")
    (py_rel / "scripts" / "run.py").write_text(
        "import json, os, sys\n"
        "data = json.loads(sys.stdin.read())\n"
        "print(json.dumps({'kg': data['grams'] / 1000.0, 'tag': os.environ.get('DEMO_TAG', '')}))\n",
        encoding="utf-8",
    )
    (py_rel / "skill.json").write_text(
        json.dumps({
            "schemaVersion": 1,
            "id": "unit-converter",
            "title": "单位换算",
            "description": "克转千克",
            "version": "1.2.0",
            "owner": "platform-team",
            "status": "ready",
            "entrypoint": "SKILL.md",
            "execution": {
                "kind": "python",
                "script": "scripts/run.py",
                "dependencies": "scripts/requirements.txt",
                "timeoutSec": 30,
            },
            "inputSchema": "schemas/input.schema.json",
            "resources": [],
            "secretRefs": ["DEMO_TAG"],
            "interface": {"category": "通用", "attachments": None, "producesArtifacts": False},
            "security": {"egress": "byok_allowed", "visibility": "all_employees"},
        }),
        encoding="utf-8",
    )
    (published_root / "unit-converter" / "current").symlink_to("releases/1.2.0/unit-converter")

    # Missing secretRef fails closed
    try:
        load_published_skills(published_root=published_root, model_pool=pool, db=InMemoryDb(), config={})
        raise AssertionError("expected SkillLoadError for missing secretRef")
    except SkillLoadError as exc:
        assert "DEMO_TAG" in str(exc)

    # Model/reasoning policies come strictly from server Agent config (agent_policies), not skill.json
    factories, metadata = load_published_skills(
        published_root=published_root,
        model_pool=pool,
        db=InMemoryDb(),
        config={
            "secrets": {"DEMO_TAG": "sandbox-ok"},
            "agent_policies": {
                "weekly-digest": {
                    "model": {"mode": "allowlist", "default": "glm-5.3", "allowed": ["glm-5.3", "glm-5.4"]},
                    "reasoning": {"mode": "locked", "default": "low", "expose": False},
                },
                "unit-converter": {
                    "model": {"mode": "locked", "default": "glm-5.3"},
                    "reasoning": {"mode": "locked", "default": "low", "expose": False},
                },
            },
        },
    )
    assert [f.id for f in factories] == ["unit-converter", "weekly-digest"]
    assert metadata["weekly-digest"]["attachments"] == {
        "accept": [".pdf", ".csv"],
        "max_bytes": 4096,
        "max_count": 3,
    }

    # Verify /v1/skills projection and sandboxed python tool execution
    app = create_v1_app(
        agents=factories,
        employee_token="tok",
        data_dir=tmp_path / "data",
        platform_models=pool.catalog(),
        skill_metadata=metadata,
    )
    with TestClient(app) as client:
        skills = {
            s["id"]: s
            for s in client.get("/v1/skills", headers={"Authorization": "Bearer tok"}).json()["skills"]
        }
        assert skills["weekly-digest"]["version"] == "1.0.0"
        assert skills["weekly-digest"]["egress"] == "display_only"
        assert skills["weekly-digest"]["attachments"]["max_bytes"] == 4096
        assert [m["id"] for m in skills["weekly-digest"]["runtime"]["model"]["allowed"]] == [
            "glm-5.3",
            "glm-5.4",
        ]
        assert skills["unit-converter"]["version"] == "1.2.0"
        assert skills["unit-converter"]["runtime"]["model"]["mode"] == "locked"

    # Resolve python AgentFactory, verify Agno Function top-level schema, and run sandboxed tool
    py_factory = next(f for f in factories if f.id == "unit-converter")
    resolved_py_agent = py_factory.resolve(
        RequestContext(input={"model_id": "glm-5.3", "reasoning_effort": "low"}),
        expected_type=Agent,
    )
    assert resolved_py_agent.tools and len(resolved_py_agent.tools) == 1
    tool_fn = resolved_py_agent.tools[0]
    assert tool_fn.name == "run_unit_converter"
    assert tool_fn.parameters["required"] == ["grams"]
    assert "grams" in tool_fn.parameters["properties"]
    assert tool_fn.skip_entrypoint_processing is True
    out = json.loads(tool_fn.entrypoint(grams=2500))
    assert out == {"kg": 2.5, "tag": "sandbox-ok"}

    app.state.v1_store.close()


def test_python_skill_tool_schema_and_readonly_references(tmp_path: Path) -> None:
    from agno.db.in_memory import InMemoryDb
    from skill_loader import load_published_skills

    pool = ModelPool.from_config({
        "base_url": "http://127.0.0.1:8080/v1",
        "api_key": "synthetic-key",
        "model": "glm-5.3",
    })
    published_root = tmp_path / "published"
    rel = published_root / "biz-query" / "releases" / "1.1.0" / "biz-query"
    (rel / "schemas").mkdir(parents=True)
    (rel / "scripts").mkdir(parents=True)
    (rel / "references").mkdir(parents=True)
    (rel / "SKILL.md").write_text("---\nname: biz-query\ndescription: 业务查询\n---\n# 业务查询\n", encoding="utf-8")
    (rel / "references" / "glossary.md").write_text("# 术语\n合作伙伴 = dept_id\n", encoding="utf-8")
    (rel / "schemas" / "input.schema.json").write_text(
        json.dumps({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "required": [],
            "properties": {},
            "additionalProperties": False,
        }),
        encoding="utf-8",
    )
    (rel / "schemas" / "tool.schema.json").write_text(
        json.dumps({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "required": ["database", "sql"],
            "properties": {
                "database": {"type": "string"},
                "sql": {"type": "string"},
            },
            "additionalProperties": False,
        }),
        encoding="utf-8",
    )
    (rel / "scripts" / "requirements.txt").write_text("\n", encoding="utf-8")
    (rel / "scripts" / "run.py").write_text(
        "import json, sys\nprint(json.dumps({'echo': json.loads(sys.stdin.read())}))\n",
        encoding="utf-8",
    )
    (rel / "skill.json").write_text(
        json.dumps({
            "schemaVersion": 1,
            "id": "biz-query",
            "title": "公司业务数据查询",
            "description": "自然语言业务查询",
            "version": "1.1.0",
            "owner": "data-team",
            "status": "ready",
            "entrypoint": "SKILL.md",
            "execution": {
                "kind": "python",
                "script": "scripts/run.py",
                "dependencies": "scripts/requirements.txt",
                "toolSchema": "schemas/tool.schema.json",
                "timeoutSec": 30,
            },
            "inputSchema": "schemas/input.schema.json",
            "resources": ["references/glossary.md"],
            "secretRefs": [],
            "interface": {"category": "通用", "attachments": None, "producesArtifacts": False},
            "security": {"egress": "display_only", "visibility": "ops_and_dev"},
        }),
        encoding="utf-8",
    )
    (published_root / "biz-query" / "current").symlink_to("releases/1.1.0/biz-query")

    factories, metadata = load_published_skills(
        published_root=published_root,
        model_pool=pool,
        db=InMemoryDb(),
        config={},
    )
    # Client /v1/skills receives empty conversational input_schema (no SQL fields shown to business users)
    assert metadata["biz-query"]["input_schema"]["properties"] == {}
    assert metadata["biz-query"]["visibility"] == "ops_and_dev"
    # Agno LLM tool receives full typed toolSchema + read-only references skill
    agent = factories[0].resolve(
        RequestContext(input={"model_id": "glm-5.3", "reasoning_effort": "low"}),
        expected_type=Agent,
    )
    assert agent.tools and agent.tools[0].parameters["required"] == ["database", "sql"]
    assert agent.skills is not None
    skill_tool_names = {t.name for t in agent.skills.get_tools()}
    assert skill_tool_names == {"get_skill_instructions", "get_skill_reference"}
    assert "get_skill_script" not in skill_tool_names


class _SlowVersionedAgent:
    def __init__(self, agent_id: str, name: str, tag: str, delay: float = 0.25) -> None:
        self.id = agent_id
        self.name = name
        self.description = f"version {tag}"
        self.tag = tag
        self.delay = delay
        self.started = asyncio.Event()
        self.cancelled_runs: list[str] = []

    def cancel_run(self, run_id: str) -> None:
        self.cancelled_runs.append(run_id)

    async def arun(self, prompt: str, *, run_id: str | None = None, **kwargs):
        async def _gen():
            self.started.set()
            yield SimpleNamespace(event="RunStarted")
            yield SimpleNamespace(event="RunContent", content=f"[{self.tag}] start:")
            steps = max(1, int(self.delay / 0.02))
            for _ in range(steps):
                await asyncio.sleep(0.02)
            yield SimpleNamespace(event="RunContent", content=f"done-{self.tag}")
            yield SimpleNamespace(event="RunCompleted", content=f"[{self.tag}] start:done-{self.tag}")

        return _gen()


def test_probes_internal_auth_and_status(tmp_path: Path) -> None:
    app = create_v1_app(
        agents=[_FakeAgent("calculator-agent", "计算器", "计算")],
        employee_token="emp-tok",
        data_dir=tmp_path,
        instance_id="gw-test-1",
        internal_admin_token="adm-secret-999",
    )
    with TestClient(app) as client:
        h = client.get("/healthz")
        assert h.status_code == 200
        assert h.json()["instance_id"] == "gw-test-1"
        assert h.json()["skill_generation"] == 1
        assert h.json()["draining"] is False

        r = client.get("/readyz")
        assert r.status_code == 200
        assert r.json()["status"] == "ready"
        assert r.json()["active_turns"] == 0

        # Internal endpoints require valid X-Internal-Token when configured
        assert client.get("/internal/status").status_code == 403
        assert client.get("/internal/status", headers={"X-Internal-Token": "wrong"}).status_code == 403
        st = client.get("/internal/status", headers={"X-Internal-Token": "adm-secret-999"})
        assert st.status_code == 200
        body = st.json()
        assert body["instance_id"] == "gw-test-1"
        assert body["store_backend"] == "sqlite"
        assert body["bus_backend"] == "in_memory"
        assert body["auth_mode"] == "legacy_static"
        assert body["skill_generation"] == 1
        assert body["skill_count"] == 1


def test_hot_reload_zero_downtime_inflight_and_failure_preservation(tmp_path: Path) -> None:
    import httpx

    v1_agent = _SlowVersionedAgent("hot-skill", "热更新技能", "v1.0.0", delay=0.25)
    v2_agent = _SlowVersionedAgent("hot-skill", "热更新技能", "v1.1.0", delay=0.04)
    loader_state: dict[str, object] = {"mode": "v1"}

    def _loader():
        mode = loader_state["mode"]
        if mode == "v1":
            return [v1_agent], {
                "hot-skill": {
                    "version": "1.0.0",
                    "category": "通用",
                    "egress": "display_only",
                    "input_schema": {"type": "object", "required": [], "properties": {}},
                }
            }
        if mode == "v2":
            return [v2_agent], {
                "hot-skill": {
                    "version": "1.1.0",
                    "category": "通用",
                    "egress": "display_only",
                    "input_schema": {"type": "object", "required": [], "properties": {}},
                }
            }
        raise ValueError("corrupted skill manifest")

    app = create_v1_app(
        agents=[],
        skill_loader=_loader,
        employee_token="emp-tok",
        internal_admin_token="adm-tok",
        data_dir=tmp_path,
        instance_id="gw-hot-1",
    )

    async def _scenario() -> None:
        emp_h = {"Authorization": "Bearer emp-tok"}
        adm_h = {"X-Internal-Token": "adm-tok"}
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                skills_v1 = (await client.get("/v1/skills", headers=emp_h)).json()["skills"]
                assert skills_v1[0]["version"] == "1.0.0"

                conv_id = (
                    await client.post("/v1/conversations", headers=emp_h, json={"skill_id": "hot-skill"})
                ).json()["id"]

                # Submit slow turn on v1.0.0
                t1_res = await client.post(
                    f"/v1/conversations/{conv_id}/turns",
                    headers=emp_h,
                    json={"message": "run v1", "inputs": {}, "attachment_ids": []},
                )
                assert t1_res.status_code == 202
                t1_id = t1_res.json()["id"]
                await asyncio.wait_for(v1_agent.started.wait(), timeout=2.0)

                # Hot-reload to v1.1.0 WHILE t1 is mid-flight!
                loader_state["mode"] = "v2"
                rel_ok = await client.post("/internal/reload-skills", headers=adm_h)
                assert rel_ok.status_code == 200
                rel_json = rel_ok.json()
                assert rel_json["ok"] is True
                assert rel_json["generation"] == 2
                assert rel_json["changed"] is True

                # /v1/skills immediately serves v1.1.0
                skills_v2 = (await client.get("/v1/skills", headers=emp_h)).json()["skills"]
                assert skills_v2[0]["version"] == "1.1.0"

                # New turn uses v1.1.0 while t1 finishes cleanly on v1.0.0
                t2_res = await client.post(
                    f"/v1/conversations/{conv_id}/turns",
                    headers=emp_h,
                    json={"message": "run v2", "inputs": {}, "attachment_ids": []},
                )
                assert t2_res.status_code == 202
                t2_id = t2_res.json()["id"]

                # Stream both to terminal
                async with client.stream("GET", f"/v1/turns/{t1_id}/events", headers=emp_h) as s1:
                    body1 = "".join([chunk async for chunk in s1.aiter_text()])
                async with client.stream("GET", f"/v1/turns/{t2_id}/events", headers=emp_h) as s2:
                    body2 = "".join([chunk async for chunk in s2.aiter_text()])

                assert "[v1.0.0] start:" in body1 and "done-v1.0.0" in body1
                assert "[v1.1.0] start:" in body2 and "done-v1.1.0" in body2

                # Broken reload fails 422 and preserves v1.1.0 snapshot intact
                loader_state["mode"] = "broken"
                rel_bad = await client.post("/internal/reload-skills", headers=adm_h)
                assert rel_bad.status_code == 422
                assert rel_bad.json()["ok"] is False
                assert rel_bad.json()["kept_generation"] == 2
                skills_still = (await client.get("/v1/skills", headers=emp_h)).json()["skills"]
                assert skills_still[0]["version"] == "1.1.0"

    asyncio.run(_scenario())


def test_graceful_drain_rejects_new_turns_and_preserves_inflight(tmp_path: Path) -> None:
    import httpx

    slow_agent = _SlowVersionedAgent("drain-skill", "优雅下线技能", "v1", delay=0.2)
    app = create_v1_app(
        agents=[slow_agent],
        employee_token="emp-tok",
        internal_admin_token="adm-tok",
        data_dir=tmp_path,
        instance_id="gw-drain-1",
    )

    async def _scenario() -> None:
        emp_h = {"Authorization": "Bearer emp-tok"}
        adm_h = {"X-Internal-Token": "adm-tok"}
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                conv_id = (
                    await client.post("/v1/conversations", headers=emp_h, json={"skill_id": "drain-skill"})
                ).json()["id"]

                payload = {"message": "inflight", "inputs": {}, "attachment_ids": []}
                t1 = await client.post(
                    f"/v1/conversations/{conv_id}/turns",
                    headers={**emp_h, "Idempotency-Key": "idem-drain-1"},
                    json=payload,
                )
                assert t1.status_code == 202
                t1_id = t1.json()["id"]
                await asyncio.wait_for(slow_agent.started.wait(), timeout=2.0)

                # Trigger graceful drain
                drain_res = await client.post("/internal/drain", headers=adm_h)
                assert drain_res.status_code == 200
                assert drain_res.json()["draining"] is True
                assert drain_res.json()["active_turns"] == 1

                # /readyz returns 503 so load balancer stops routing new traffic
                ready = await client.get("/readyz")
                assert ready.status_code == 503
                assert ready.json()["status"] == "draining"

                # New turns get 503 Retry-After: 2
                rejected = await client.post(
                    f"/v1/conversations/{conv_id}/turns",
                    headers=emp_h,
                    json={"message": "new turn while draining", "inputs": {}, "attachment_ids": []},
                )
                assert rejected.status_code == 503
                assert rejected.headers.get("retry-after") == "2"

                # Idempotent replay of existing turn still returns 200
                replay = await client.post(
                    f"/v1/conversations/{conv_id}/turns",
                    headers={**emp_h, "Idempotency-Key": "idem-drain-1"},
                    json=payload,
                )
                assert replay.status_code == 200
                assert replay.json()["id"] == t1_id

                # In-flight turn finishes cleanly
                async with client.stream("GET", f"/v1/turns/{t1_id}/events", headers=emp_h) as stream:
                    text = "".join([chunk async for chunk in stream.aiter_text()])
                assert "done-v1" in text
                assert "event: terminal" in text

                st = (await client.get("/internal/status", headers=adm_h)).json()
                assert st["active_turns"] == 0

    asyncio.run(_scenario())


def test_cross_replica_sse_cancel_and_cluster_skill_reload(tmp_path: Path) -> None:
    import httpx
    from test_v1_bus_and_registry import _FakeAsyncRedisClient, _FakeRedisServer
    from v1_bus import RedisEventBus
    from v1_store import SqliteV1Store

    shared_store = SqliteV1Store(
        tmp_path / "shared_v1.db",
        tmp_path / "shared_artifacts",
        recover_on_init=False,
    )
    fake_redis = _FakeRedisServer()
    bus_a = RedisEventBus(
        async_redis_client=_FakeAsyncRedisClient(fake_redis),
        instance_id="replica-a",
    )
    bus_b = RedisEventBus(
        async_redis_client=_FakeAsyncRedisClient(fake_redis),
        instance_id="replica-b",
    )

    shared_version = {"ver": "1.0.0"}

    def _make_loader(tag_prefix: str):
        def _loader():
            ver = shared_version["ver"]
            return [
                _SlowVersionedAgent("cluster-skill", "集群技能", f"{tag_prefix}-{ver}", delay=0.12)
            ], {
                "cluster-skill": {
                    "version": ver,
                    "category": "通用",
                    "egress": "byok_allowed",
                    "input_schema": {"type": "object", "required": [], "properties": {}},
                }
            }

        return _loader

    slow_cancel_a = _SlowVersionedAgent("cancel-skill", "可取消技能", "slow", delay=2.0)
    slow_cancel_b = _SlowVersionedAgent("cancel-skill", "可取消技能", "slow", delay=2.0)

    app_a = create_v1_app(
        agents=[slow_cancel_a],
        skill_loader=_make_loader("A"),
        employee_token="emp-tok",
        internal_admin_token="adm-tok",
        data_dir=tmp_path,
        store=shared_store,
        event_bus=bus_a,
        instance_id="replica-a",
    )
    app_b = create_v1_app(
        agents=[slow_cancel_b],
        skill_loader=_make_loader("B"),
        employee_token="emp-tok",
        internal_admin_token="adm-tok",
        data_dir=tmp_path,
        store=shared_store,
        event_bus=bus_b,
        instance_id="replica-b",
    )

    async def _scenario() -> None:
        emp_h = {"Authorization": "Bearer emp-tok"}
        adm_h = {"X-Internal-Token": "adm-tok"}
        async with app_a.router.lifespan_context(app_a), app_b.router.lifespan_context(app_b):
            client_a = httpx.AsyncClient(transport=httpx.ASGITransport(app=app_a), base_url="http://replica-a")
            client_b = httpx.AsyncClient(transport=httpx.ASGITransport(app=app_b), base_url="http://replica-b")
            try:
                # 1. Cross-replica SSE: submit on replica A, stream live events from replica B
                conv_id = (
                    await client_a.post("/v1/conversations", headers=emp_h, json={"skill_id": "cluster-skill"})
                ).json()["id"]
                t1_id = (
                    await client_a.post(
                        f"/v1/conversations/{conv_id}/turns",
                        headers=emp_h,
                        json={"message": "hello cluster", "inputs": {}, "attachment_ids": []},
                    )
                ).json()["id"]
                async with client_b.stream("GET", f"/v1/turns/{t1_id}/events", headers=emp_h) as stream_b:
                    sse_b = "".join([chunk async for chunk in stream_b.aiter_text()])
                assert "done-A-1.0.0" in sse_b
                assert "event: terminal" in sse_b

                # 2. Cross-replica cancel: start long turn on replica A, cancel via replica B
                conv_c = (
                    await client_a.post("/v1/conversations", headers=emp_h, json={"skill_id": "cancel-skill"})
                ).json()["id"]
                tc_id = (
                    await client_a.post(
                        f"/v1/conversations/{conv_c}/turns",
                        headers=emp_h,
                        json={"message": "long work", "inputs": {}, "attachment_ids": []},
                    )
                ).json()["id"]
                await asyncio.wait_for(slow_cancel_a.started.wait(), timeout=2.0)

                cancel_res = await client_b.post(f"/v1/turns/{tc_id}/cancel", headers=emp_h)
                assert cancel_res.status_code == 202

                # Wait until replica A transitions turn to cancelled
                for _ in range(50):
                    t_detail = (await client_a.get(f"/v1/turns/{tc_id}", headers=emp_h)).json()["turn"]
                    if t_detail["status"] == "cancelled":
                        break
                    await asyncio.sleep(0.02)
                assert t_detail["status"] == "cancelled"
                assert tc_id in slow_cancel_a.cancelled_runs

                # 3. Cluster skill reload broadcast: trigger on replica A, replica B auto-reloads
                shared_version["ver"] = "2.0.0"
                rel_res = await client_a.post("/internal/reload-skills", headers=adm_h)
                assert rel_res.status_code == 200
                assert rel_res.json()["broadcast"] is True

                for _ in range(50):
                    st_b = (await client_b.get("/internal/status", headers=adm_h)).json()
                    if st_b["skill_generation"] == 2:
                        break
                    await asyncio.sleep(0.02)
                assert st_b["skill_generation"] == 2
                skills_b = {
                    s["id"]: s
                    for s in (await client_b.get("/v1/skills", headers=emp_h)).json()["skills"]
                }
                assert skills_b["cluster-skill"]["version"] == "2.0.0"
            finally:
                await client_a.aclose()
                await client_b.aclose()

    asyncio.run(_scenario())
    shared_store.close()


def test_sanitized_progress_events_stream_and_block_technical_leaks(tmp_path: Path) -> None:
    from skill_loader import PROGRESS_CALLBACK, _run_script_subprocess  # noqa: E402
    from v1_gateway import _describe_tool_progress, _sanitize_progress_detail  # noqa: E402

    # 1. Sanitizer blocks SQL, internal table names, file paths, and internal tool params
    assert _sanitize_progress_detail("正在核对头程成本批次与发货计划") == "正在核对头程成本批次与发货计划"
    assert _sanitize_progress_detail("SELECT * FROM sellfox_finance_msku_monthly") is None
    assert _sanitize_progress_detail("读取 SKILL.md 规则") is None
    assert _sanitize_progress_detail("audit_type=cost_troubleshoot") is None
    assert _sanitize_progress_detail("查询 dm_transport_cost_batch 表") is None

    # 2. Tool descriptions expose only sanitized business labels
    assert _describe_tool_progress(
        "run_amazon_finance_audit",
        {"audit_type": "cost_troubleshoot", "month": "2026-09", "parent_asin": "B0GY8FLXGB", "shop_ids": "500493"},
    ) == ("script", "正在排查利润报表与成本扣减链路（2026-09 · 父 ASIN B0GY8FLXGB）")
    assert _describe_tool_progress(
        "run_mysql_readonly",
        {"database": "amazon", "sql": "SELECT * FROM sellfox_online_product"},
    ) == ("script", "正在执行公司业务数据只读查询")
    assert _describe_tool_progress("get_skill_reference", {"reference_name": "java-cost-chain.md"}) == (
        "tool",
        "正在查阅业务口径与排查规则",
    )

    # 3. Subprocess helper streams @@PROGRESS@@ stderr lines without polluting stdout or error stderr
    script_file = tmp_path / "progress_script.py"
    script_file.write_text(
        "import json, sys\n"
        "print('@@PROGRESS@@ 正在定位目标子商品', file=sys.stderr, flush=True)\n"
        "print('@@PROGRESS@@ SELECT * FROM sellfox_online_product', file=sys.stderr, flush=True)\n"
        "print('@@PROGRESS@@ 正在核对头程成本批次', file=sys.stderr, flush=True)\n"
        "print(json.dumps({'ok': True}))\n",
        encoding="utf-8",
    )
    captured: list[tuple[str, str]] = []
    rc, stdout, stderr = _run_script_subprocess(
        script_path=script_file,
        payload={},
        timeout_sec=5.0,
        injected_env={},
        on_progress=lambda st, detail: captured.append((st, detail)),
    )
    assert rc == 0
    assert json.loads(stdout) == {"ok": True}
    assert stderr == ""
    assert captured[0] == ("script", "正在定位目标子商品")
    assert captured[-1] == ("script", "正在核对头程成本批次")

    # 4. End-to-end SSE turn emits sanitized stage details & filters leaked script progress
    class _ProgressAgent:
        id = "amazon-finance-audit"
        name = "亚马逊财务利润与结算排查"
        description = "财务排查"

        async def arun(self, prompt: str, **kwargs):
            async def _gen():
                yield SimpleNamespace(event="RunStarted")
                yield SimpleNamespace(
                    event="ToolCallStarted",
                    tool=SimpleNamespace(
                        tool_name="run_amazon_finance_audit",
                        tool_args={"audit_type": "cost_troubleshoot", "month": "2026-09", "parent_asin": "B0GY8FLXGB"},
                    ),
                )
                cb = PROGRESS_CALLBACK.get()
                assert cb is not None
                cb("script", "正在按父 ASIN 查找子商品清单")
                cb("script", "SELECT * FROM dm_transport_cost_batch")
                cb("script", "正在核对头程成本批次与发货计划")
                await asyncio.sleep(0.02)
                yield SimpleNamespace(event="ToolCallCompleted")
                yield SimpleNamespace(event="ModelRequestStarted")
                yield SimpleNamespace(event="RunContent", content="核查完成。")
                yield SimpleNamespace(event="RunCompleted", content="核查完成。")

            return _gen()

    app = create_v1_app(
        agents=[_ProgressAgent()],
        employee_token="tok-progress",
        data_dir=tmp_path / "gw",
    )
    headers = {"Authorization": "Bearer tok-progress"}
    with TestClient(app) as client:
        conv_id = client.post("/v1/conversations", headers=headers, json={"skill_id": "amazon-finance-audit"}).json()["id"]
        turn_id = client.post(
            f"/v1/conversations/{conv_id}/turns",
            headers=headers,
            json={"message": "排查利润异常", "inputs": {}, "attachment_ids": []},
        ).json()["id"]
        sse_text = ""
        with client.stream("GET", f"/v1/turns/{turn_id}/events", headers=headers) as stream:
            for chunk in stream.iter_text():
                sse_text += chunk

    assert "正在排查利润报表与成本扣减链路（2026-09 · 父 ASIN B0GY8FLXGB）" in sse_text
    assert "正在按父 ASIN 查找子商品清单" in sse_text
    assert "正在核对头程成本批次与发货计划" in sse_text
    assert "正在结合核查数据整理业务结论" in sse_text
    assert "SELECT * FROM" not in sse_text
    assert "dm_transport_cost_batch" not in sse_text
    assert "event: terminal" in sse_text


class _RecordingEmployeeAgent:
    """Fake agent capturing user_id and session_id passed to arun()."""

    def __init__(self, agent_id: str, name: str, description: str) -> None:
        self.id = agent_id
        self.name = name
        self.description = description
        self.calls: list[dict[str, object]] = []

    async def arun(
        self,
        prompt: str,
        *,
        user_id: str | None = None,
        session_id: str | None = None,
        run_id: str | None = None,
        **kwargs,
    ):
        self.calls.append({
            "prompt": prompt,
            "user_id": user_id,
            "session_id": session_id,
            "run_id": run_id,
        })

        async def _gen():
            yield SimpleNamespace(event="RunStarted")
            yield SimpleNamespace(event="RunContent", content=f"ok:{user_id}")
            yield SimpleNamespace(event="RunCompleted", content=f"ok:{user_id}")

        return _gen()


def _build_mock_erp_harness():
    """Create a stateful offline mock Yudao ERP OAuth 2.0 handler for gateway E2E tests."""
    from urllib.parse import parse_qs

    import httpx

    # Map (tenant_id, username) -> mutable user profile/roles/permissions
    users: dict[tuple[int, str], dict[str, object]] = {
        (1, "fin.chen"): {
            "id": 101,
            "username": "fin.chen",
            "nickname": "陈财务",
            "password": "fin-password",
            "dept": {"id": 103, "name": "财务部"},
            "roles": ["finance"],
            "permissions": ["ai:skill:amazon-finance-audit"],
        },
        (1, "ops.lin"): {
            "id": 102,
            "username": "ops.lin",
            "nickname": "林运营",
            "password": "ops-password",
            "dept": {"id": 108, "name": "运营部"},
            "roles": ["ops"],
            "permissions": [],
        },
        (202, "hk.chen"): {
            "id": 101,
            "username": "hk.chen",
            "nickname": "港租户员工",
            "password": "hk-password",
            "dept": {"id": 210, "name": "海外运营部"},
            "roles": ["ops"],
            "permissions": [],
        },
        (1, "admin.wang"): {
            "id": 1,
            "username": "admin.wang",
            "nickname": "王超管",
            "password": "admin-password",
            "dept": {"id": 100, "name": "总经办"},
            "roles": ["super_admin"],
            "permissions": [],
        },
    }
    sso_codes: dict[str, tuple[int, str]] = {
        "sso-code-ops": (1, "ops.lin"),
        "sso-code-fin": (1, "fin.chen"),
    }
    tokens: dict[str, tuple[int, str]] = {}
    refresh_tokens: dict[str, tuple[int, str]] = {}
    revoked_erp_tokens: list[str] = []
    seq = {"n": 0}

    def _mint(tenant_id: int, username: str) -> dict[str, object]:
        seq["n"] += 1
        at = f"erp-at-{seq['n']}"
        rt = f"erp-rt-{seq['n']}"
        tokens[at] = (tenant_id, username)
        refresh_tokens[rt] = (tenant_id, username)
        return {
            "access_token": at,
            "refresh_token": rt,
            "token_type": "bearer",
            "expires_in": 1800,
            "scope": "user.read",
        }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/admin-api/system/tenant/simple-list":
            return httpx.Response(
                200,
                json={"code": 0, "data": [{"id": 1, "name": "st"}, {"id": 202, "name": "斯域电商"}]},
            )
        if path == "/admin-api/system/tenant/get-id-by-name":
            name = request.url.params.get("name", "")
            by_name = {"st": 1, "斯域电商": 202}
            return httpx.Response(200, json={"code": 0, "data": by_name.get(name)})
        if request.method == "DELETE" and path == "/admin-api/system/oauth2/token":
            tok = request.url.params.get("token", "")
            revoked_erp_tokens.append(tok)
            tokens.pop(tok, None)
            return httpx.Response(200, json={"code": 0, "data": True})
        if request.method == "POST" and path == "/admin-api/system/oauth2/token":
            tid = int(request.headers.get("tenant-id", "0"))
            form = parse_qs(request.content.decode("utf-8"))
            grant = form.get("grant_type", [""])[0]
            if grant == "password":
                uname = form.get("username", [""])[0]
                pw = form.get("password", [""])[0]
                user = users.get((tid, uname))
                if user is None or user["password"] != pw:
                    return httpx.Response(200, json={"code": 1002000000, "msg": "账号或密码不正确"})
                return httpx.Response(200, json={"code": 0, "data": _mint(tid, uname)})
            if grant == "authorization_code":
                code = form.get("code", [""])[0]
                mapped = sso_codes.get(code)
                if mapped is None or mapped[0] != tid:
                    return httpx.Response(200, json={"code": 401, "msg": "授权码无效"})
                return httpx.Response(200, json={"code": 0, "data": _mint(tid, mapped[1])})
            if grant == "refresh_token":
                rt = form.get("refresh_token", [""])[0]
                mapped = refresh_tokens.get(rt)
                if mapped is None or mapped[0] != tid:
                    return httpx.Response(200, json={"code": 401, "msg": "刷新令牌无效"})
                return httpx.Response(200, json={"code": 0, "data": _mint(tid, mapped[1])})
        if request.method == "POST" and path == "/admin-api/system/oauth2/check-token":
            form = parse_qs(request.content.decode("utf-8"))
            tok = form.get("token", [""])[0]
            mapped = tokens.get(tok)
            if mapped is None:
                return httpx.Response(200, json={"code": 401, "msg": "令牌已失效"})
            user = users[mapped]
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {"user_id": user["id"], "tenant_id": mapped[0], "scopes": ["user.read"]},
                },
            )
        if path in (
            "/admin-api/system/oauth2/user/get",
            "/admin-api/system/auth/get-permission-info",
        ):
            auth_h = request.headers.get("authorization", "")
            tok = auth_h[7:] if auth_h.startswith("Bearer ") else ""
            mapped = tokens.get(tok)
            if mapped is None:
                return httpx.Response(200, json={"code": 401, "msg": "令牌已失效"})
            user = users[mapped]
            if path == "/admin-api/system/oauth2/user/get":
                return httpx.Response(
                    200,
                    json={
                        "code": 0,
                        "data": {
                            "id": user["id"],
                            "username": user["username"],
                            "nickname": user["nickname"],
                            "dept": user["dept"],
                        },
                    },
                )
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "user": {
                            "id": user["id"],
                            "username": user["username"],
                            "nickname": user["nickname"],
                        },
                        "roles": list(user["roles"]),  # type: ignore[arg-type]
                        "permissions": list(user["permissions"]),  # type: ignore[arg-type]
                    },
                },
            )
        return httpx.Response(404, json={"code": 404, "msg": "not found"})

    return handler, users, revoked_erp_tokens


import inspect as _inspect  # noqa: E402
import tempfile as _tempfile  # noqa: E402
import unittest as _unittest  # noqa: E402


class TestV1GatewayErpAuthAndRbac(_unittest.TestCase):
    """End-to-end FastAPI gateway tests for ERP OAuth 2.0, hybrid auth, tenant isolation, and RBAC."""

    def setUp(self) -> None:
        self._tmp = _tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _make_auth_service(
        self,
        *,
        mode: str = "erp_oauth2",
        legacy_token: str = "",
        skill_access: dict[str, object] | None = None,
    ):
        import httpx
        from v1_auth import (
            AuthConfig,
            ErpOAuth2Config,
            SkillAccessRule,
            SqliteAuthSessionStore,
            V1AuthService,
            YudaoOAuth2Client,
        )

        handler, users, revoked = _build_mock_erp_harness()
        erp_cfg = ErpOAuth2Config(
            base_url="https://erp.internal.test",
            sso_authorize_url="https://erp-web.internal.test/sso",
            client_id="ai-workspace",
            client_secret="test-secret",
            scopes="user.read",
            password_login_enabled=True,
            default_tenant_id=1,
            tenants=({"id": 1, "name": "st"}, {"id": 202, "name": "斯域电商"}),
        )
        rules: dict[str, SkillAccessRule] = {}
        for sid, rule in (skill_access or {}).items():
            assert isinstance(rule, SkillAccessRule)
            rules[sid] = rule
        auth_cfg = AuthConfig(
            mode=mode,
            legacy_employee_token=legacy_token,
            legacy_employee_id="mvp-legacy",
            legacy_display_name="Legacy User",
            skill_access=rules,
            erp_oauth2=erp_cfg,
        )
        store = SqliteAuthSessionStore(self.tmp_dir / "company_v1.db")
        erp_client = YudaoOAuth2Client(erp_cfg, transport=httpx.MockTransport(handler))
        svc = V1AuthService(auth_cfg, session_store=store, erp_client=erp_client)
        svc._owns_store = True
        svc._owns_erp_client = True
        return svc, users, revoked

    def test_erp_oauth2_auth_endpoints_lifecycle_and_cache_control(self) -> None:
        svc, _, revoked = self._make_auth_service(mode="erp_oauth2")
        app = create_v1_app(
            agents=[_RecordingEmployeeAgent("general-helper", "通用助手", "通用")],
            data_dir=self.tmp_dir,
            auth_service=svc,
            internal_admin_token="adm-tok",
        )
        try:
            with TestClient(app) as client:
                # /internal/status reports auth_mode
                st = client.get("/internal/status", headers={"X-Internal-Token": "adm-tok"})
                self.assertEqual(st.status_code, 200)
                self.assertEqual(st.json()["auth_mode"], "erp_oauth2")

                # 1. GET /v1/auth/config (public, no Bearer, Cache-Control: no-store)
                cfg_res = client.get("/v1/auth/config")
                self.assertEqual(cfg_res.status_code, 200)
                self.assertEqual(cfg_res.headers.get("cache-control"), "no-store")
                cfg = cfg_res.json()
                self.assertEqual(cfg["mode"], "erp_oauth2")
                self.assertTrue(cfg["password_login_enabled"])
                self.assertTrue(cfg["sso_enabled"])
                self.assertEqual(cfg["tenants"], [])
                self.assertIsNone(cfg["default_tenant_id"])

                # 2. Invalid credentials -> 401 with Cache-Control: no-store
                bad_login = client.post(
                    "/v1/auth/login",
                    json={"tenant_id": 1, "username": "fin.chen", "password": "wrong"},
                )
                self.assertEqual(bad_login.status_code, 401)
                self.assertEqual(bad_login.headers.get("cache-control"), "no-store")
                self.assertEqual(bad_login.json()["error"]["code"], "invalid_credentials")

                # Malformed JSON -> 422 with Cache-Control: no-store
                bad_json = client.post(
                    "/v1/auth/login",
                    content="not-json",
                    headers={"Content-Type": "application/json"},
                )
                self.assertEqual(bad_json.status_code, 422)
                self.assertEqual(bad_json.headers.get("cache-control"), "no-store")

                # 3. POST /v1/auth/login -> 200 BFF session
                login_res = client.post(
                    "/v1/auth/login",
                    json={"tenant_id": 1, "username": "fin.chen", "password": "fin-password"},
                )
                self.assertEqual(login_res.status_code, 200)
                self.assertEqual(login_res.headers.get("cache-control"), "no-store")
                login_body = login_res.json()
                old_at = login_body["access_token"]
                old_rt = login_body["refresh_token"]
                self.assertTrue(old_at.startswith("dsh_at_"))
                self.assertTrue(old_rt.startswith("dsh_rt_"))
                self.assertEqual(login_body["me"]["employee_id"], "t1:u101")
                self.assertEqual(login_body["me"]["dept_name"], "财务部")
                self.assertEqual(login_body["me"]["roles"], ["finance"])

                # /v1/me returns full identity
                me_res = client.get("/v1/me", headers={"Authorization": f"Bearer {old_at}"})
                self.assertEqual(me_res.status_code, 200)
                self.assertEqual(me_res.json()["employee_id"], "t1:u101")
                self.assertEqual(me_res.json()["auth_source"], "erp_oauth2")

                # 4. POST /v1/auth/sso/exchange -> 200 BFF session
                sso_res = client.post(
                    "/v1/auth/sso/exchange",
                    json={
                        "tenant_id": 1,
                        "code": "sso-code-ops",
                        "redirect_uri": "http://127.0.0.1:43210/callback",
                        "state": "state-xyz",
                    },
                )
                self.assertEqual(sso_res.status_code, 200)
                self.assertEqual(sso_res.headers.get("cache-control"), "no-store")
                sso_body = sso_res.json()
                self.assertEqual(sso_body["me"]["employee_id"], "t1:u102")
                sso_me = client.get(
                    "/v1/me",
                    headers={"Authorization": f"Bearer {sso_body['access_token']}"},
                )
                self.assertEqual(sso_me.status_code, 200)
                self.assertEqual(sso_me.json()["display_name"], "林运营")

                # 5. POST /v1/auth/refresh -> rotates tokens; old AT/RT rejected 401, new AT 200
                ref_res = client.post("/v1/auth/refresh", json={"refresh_token": old_rt})
                self.assertEqual(ref_res.status_code, 200)
                self.assertEqual(ref_res.headers.get("cache-control"), "no-store")
                new_at = ref_res.json()["access_token"]
                new_rt = ref_res.json()["refresh_token"]
                self.assertNotEqual(new_at, old_at)
                self.assertNotEqual(new_rt, old_rt)

                self.assertEqual(
                    client.get("/v1/me", headers={"Authorization": f"Bearer {old_at}"}).status_code,
                    401,
                )
                replay_rt = client.post("/v1/auth/refresh", json={"refresh_token": old_rt})
                self.assertEqual(replay_rt.status_code, 401)
                self.assertEqual(replay_rt.headers.get("cache-control"), "no-store")
                self.assertEqual(
                    client.get("/v1/me", headers={"Authorization": f"Bearer {new_at}"}).status_code,
                    200,
                )

                # 6. POST /v1/auth/logout -> 200, revokes local & upstream ERP token; post-logout 401
                logout_res = client.post(
                    "/v1/auth/logout",
                    headers={"Authorization": f"Bearer {new_at}"},
                    json={"refresh_token": new_rt},
                )
                self.assertEqual(logout_res.status_code, 200)
                self.assertEqual(logout_res.headers.get("cache-control"), "no-store")
                self.assertEqual(logout_res.json(), {"logged_out": True})
                self.assertEqual(len(revoked), 1)
                self.assertEqual(
                    client.get("/v1/me", headers={"Authorization": f"Bearer {new_at}"}).status_code,
                    401,
                )
                self.assertEqual(
                    client.post("/v1/auth/refresh", json={"refresh_token": new_rt}).status_code,
                    401,
                )
        finally:
            asyncio.run(svc.aclose())

    def test_hybrid_mode_and_auth_config_auto_construction(self) -> None:
        # 1. Auto-constructed V1AuthService via auth_config dict + lifespan aclose
        auto_app = create_v1_app(
            agents=[_RecordingEmployeeAgent("general-helper", "通用助手", "通用")],
            employee_token="static-hybrid-tok",
            employee_id="mvp-auto",
            display_name="Auto Legacy",
            data_dir=self.tmp_dir / "auto",
            internal_admin_token="adm-tok",
            auth_config={
                "mode": "hybrid",
                "erp_oauth2": {
                    "base_url": "https://erp.auto.test",
                    "client_id": "ai-workspace",
                    "tenants": [{"id": 1, "name": "st"}],
                },
            },
        )
        with TestClient(auto_app) as client:
            st = client.get("/internal/status", headers={"X-Internal-Token": "adm-tok"})
            self.assertEqual(st.status_code, 200)
            self.assertEqual(st.json()["auth_mode"], "hybrid")
            me = client.get("/v1/me", headers={"Authorization": "Bearer static-hybrid-tok"})
            self.assertEqual(me.status_code, 200)
            self.assertEqual(me.json()["employee_id"], "mvp-auto")
            self.assertEqual(me.json()["auth_source"], "legacy_static")
        # Lifespan shutdown must have closed the owned auth session store cleanly
        self.assertTrue(auto_app.state.auth_service._store._closed)

        # 2. Hybrid mode accepts both ERP BFF token and legacy static token with full isolation
        svc, _, _ = self._make_auth_service(mode="hybrid", legacy_token="static-hybrid-tok")
        app = create_v1_app(
            agents=[_RecordingEmployeeAgent("general-helper", "通用助手", "通用")],
            data_dir=self.tmp_dir / "hybrid_live",
            auth_service=svc,
        )
        try:
            with TestClient(app) as client:
                login = client.post(
                    "/v1/auth/login",
                    json={"tenant_id": 1, "username": "fin.chen", "password": "fin-password"},
                )
                self.assertEqual(login.status_code, 200)
                bff_h = {"Authorization": f"Bearer {login.json()['access_token']}"}
                legacy_h = {"Authorization": "Bearer static-hybrid-tok"}

                self.assertEqual(client.get("/v1/me", headers=bff_h).json()["employee_id"], "t1:u101")
                self.assertEqual(
                    client.get("/v1/me", headers=legacy_h).json()["employee_id"], "mvp-legacy"
                )

                conv_bff = client.post(
                    "/v1/conversations", headers=bff_h, json={"skill_id": "general-helper"}
                ).json()["id"]
                self.assertEqual(
                    client.get(f"/v1/conversations/{conv_bff}", headers=legacy_h).status_code,
                    404,
                )
        finally:
            asyncio.run(svc.aclose())

        # 3. erp_oauth2 strictly rejects static token
        svc_strict, _, _ = self._make_auth_service(
            mode="erp_oauth2", legacy_token="static-hybrid-tok"
        )
        strict_app = create_v1_app(
            agents=[_RecordingEmployeeAgent("general-helper", "通用助手", "通用")],
            data_dir=self.tmp_dir / "strict",
            auth_service=svc_strict,
        )
        try:
            with TestClient(strict_app) as client:
                self.assertEqual(
                    client.get("/v1/me", headers={"Authorization": "Bearer static-hybrid-tok"}).status_code,
                    401,
                )
        finally:
            asyncio.run(svc_strict.aclose())

    def test_multi_employee_same_tenant_and_cross_tenant_data_isolation(self) -> None:
        import base64

        svc, _, _ = self._make_auth_service(mode="erp_oauth2")
        agent = _RecordingEmployeeAgent("general-helper", "通用助手", "通用")
        app = create_v1_app(
            agents=[agent],
            data_dir=self.tmp_dir,
            auth_service=svc,
            skill_metadata={
                "general-helper": {
                    "version": "1.0.0",
                    "category": "通用",
                    "egress": "byok_allowed",
                    "visibility": "all_employees",
                    "attachments": {"accept": [".txt"], "max_bytes": 4096, "max_count": 2},
                    "input_schema": {"type": "object", "required": [], "properties": {}},
                }
            },
        )
        try:
            with TestClient(app) as client:
                t1_u101_at = client.post(
                    "/v1/auth/login",
                    json={"tenant_id": 1, "username": "fin.chen", "password": "fin-password"},
                ).json()["access_token"]
                t1_u102_at = client.post(
                    "/v1/auth/login",
                    json={"tenant_id": 1, "username": "ops.lin", "password": "ops-password"},
                ).json()["access_token"]
                t202_u101_at = client.post(
                    "/v1/auth/login",
                    json={"tenant_id": 202, "username": "hk.chen", "password": "hk-password"},
                ).json()["access_token"]

                h_u101 = {"Authorization": f"Bearer {t1_u101_at}"}
                h_u102 = {"Authorization": f"Bearer {t1_u102_at}"}
                h_t202 = {"Authorization": f"Bearer {t202_u101_at}"}

                # Confirm tenant-scoped employee_id distinguishes t1:u101 vs t202:u101
                self.assertEqual(client.get("/v1/me", headers=h_u101).json()["employee_id"], "t1:u101")
                self.assertEqual(client.get("/v1/me", headers=h_u102).json()["employee_id"], "t1:u102")
                self.assertEqual(client.get("/v1/me", headers=h_t202).json()["employee_id"], "t202:u101")

                # t1:u101 uploads attachment, creates conversation, executes turn, downloads artifact
                upload_res = client.post(
                    "/v1/uploads",
                    headers=h_u101,
                    json={
                        "skill_id": "general-helper",
                        "filename": "report.txt",
                        "mime_type": "text/plain",
                        "content_base64": base64.b64encode(b"secret-finance-data").decode("ascii"),
                    },
                )
                self.assertEqual(upload_res.status_code, 201)
                att_id = upload_res.json()["artifact"]["id"]

                conv_res = client.post(
                    "/v1/conversations",
                    headers=h_u101,
                    json={"skill_id": "general-helper"},
                )
                self.assertEqual(conv_res.status_code, 201)
                conv_id = conv_res.json()["id"]

                turn_res = client.post(
                    f"/v1/conversations/{conv_id}/turns",
                    headers=h_u101,
                    json={"message": "请汇总附件", "inputs": {}, "attachment_ids": [att_id]},
                )
                self.assertEqual(turn_res.status_code, 202)
                turn_id = turn_res.json()["id"]

                with client.stream("GET", f"/v1/turns/{turn_id}/events", headers=h_u101) as stream:
                    self.assertEqual(stream.status_code, 200)
                    sse_body = "".join(stream.iter_text())
                self.assertIn("ok:t1:u101", sse_body)
                self.assertIn("event: terminal", sse_body)
                self.assertEqual(agent.calls[0]["user_id"], "t1:u101")
                self.assertEqual(agent.calls[0]["session_id"], conv_id)

                dl_ok = client.get(f"/v1/artifacts/{att_id}/download", headers=h_u101)
                self.assertEqual(dl_ok.status_code, 200)
                self.assertEqual(dl_ok.content, b"secret-finance-data")

                # Both same-tenant peer (t1:u102) and cross-tenant same-user-id (t202:u101) are strictly isolated
                for other_name, other_h in (("t1:u102", h_u102), ("t202:u101", h_t202)):
                    with self.subTest(other=other_name):
                        listed = client.get("/v1/conversations", headers=other_h)
                        self.assertEqual(listed.status_code, 200)
                        self.assertEqual(listed.json()["conversations"], [])
                        self.assertEqual(
                            client.get(f"/v1/conversations/{conv_id}", headers=other_h).status_code,
                            404,
                        )
                        self.assertEqual(
                            client.post(
                                f"/v1/conversations/{conv_id}/turns",
                                headers=other_h,
                                json={"message": "hijack", "inputs": {}, "attachment_ids": []},
                            ).status_code,
                            404,
                        )
                        self.assertEqual(
                            client.get(f"/v1/turns/{turn_id}", headers=other_h).status_code,
                            404,
                        )
                        self.assertEqual(
                            client.get(f"/v1/turns/{turn_id}/events", headers=other_h).status_code,
                            404,
                        )
                        self.assertEqual(
                            client.post(f"/v1/turns/{turn_id}/cancel", headers=other_h).status_code,
                            404,
                        )
                        self.assertEqual(
                            client.post(
                                f"/v1/turns/{turn_id}/inputs",
                                headers=other_h,
                                json={"request_id": "r1", "value": "x"},
                            ).status_code,
                            404,
                        )
                        self.assertEqual(
                            client.get(f"/v1/artifacts/{att_id}/download", headers=other_h).status_code,
                            404,
                        )

                # Same-tenant peer also cannot attach t1:u101's artifact to their own conversation
                peer_conv = client.post(
                    "/v1/conversations",
                    headers=h_u102,
                    json={"skill_id": "general-helper"},
                ).json()["id"]
                cross_att = client.post(
                    f"/v1/conversations/{peer_conv}/turns",
                    headers=h_u102,
                    json={"message": "steal", "inputs": {}, "attachment_ids": [att_id]},
                )
                self.assertEqual(cross_att.status_code, 422)
        finally:
            asyncio.run(svc.aclose())

    def test_rbac_skill_filtering_403_enforcement_and_role_revocation(self) -> None:
        import base64

        from v1_auth import SkillAccessRule

        svc, users, _ = self._make_auth_service(
            mode="erp_oauth2",
            skill_access={
                "amazon-finance-audit": SkillAccessRule(
                    visibility="restricted",
                    allowed_roles=("finance",),
                    required_permissions=("ai:skill:amazon-finance-audit",),
                ),
            },
        )
        agents = [
            _RecordingEmployeeAgent("general-helper", "通用助手", "通用"),
            _RecordingEmployeeAgent("amazon-finance-audit", "亚马逊财务排查", "财务"),
            _RecordingEmployeeAgent("ops-readonly", "只读排查", "运维"),
        ]
        app = create_v1_app(
            agents=agents,
            data_dir=self.tmp_dir,
            auth_service=svc,
            skill_metadata={
                "general-helper": {
                    "version": "1.0.0",
                    "category": "通用",
                    "egress": "byok_allowed",
                    "visibility": "all_employees",
                    "input_schema": {"type": "object", "required": [], "properties": {}},
                },
                "amazon-finance-audit": {
                    "version": "1.0.0",
                    "category": "财务",
                    "egress": "display_only",
                    "visibility": "restricted",
                    "allowed_roles": ["finance"],
                    "attachments": {"accept": [".csv"], "max_bytes": 4096, "max_count": 2},
                    "input_schema": {"type": "object", "required": [], "properties": {}},
                },
                "ops-readonly": {
                    "version": "1.0.0",
                    "category": "运维",
                    "egress": "display_only",
                    "visibility": "ops_and_dev",
                    "input_schema": {"type": "object", "required": [], "properties": {}},
                },
            },
        )
        try:
            with TestClient(app) as client:
                fin_login = client.post(
                    "/v1/auth/login",
                    json={"tenant_id": 1, "username": "fin.chen", "password": "fin-password"},
                ).json()
                ops_login = client.post(
                    "/v1/auth/login",
                    json={"tenant_id": 1, "username": "ops.lin", "password": "ops-password"},
                ).json()
                adm_login = client.post(
                    "/v1/auth/login",
                    json={"tenant_id": 1, "username": "admin.wang", "password": "admin-password"},
                ).json()

                h_fin = {"Authorization": f"Bearer {fin_login['access_token']}"}
                h_ops = {"Authorization": f"Bearer {ops_login['access_token']}"}
                h_adm = {"Authorization": f"Bearer {adm_login['access_token']}"}

                # 1. Finance user sees general + amazon-finance-audit (not ops-readonly) and no internal keys leak
                fin_skills = client.get("/v1/skills", headers=h_fin).json()["skills"]
                self.assertEqual([s["id"] for s in fin_skills], ["general-helper", "amazon-finance-audit"])
                for spec in fin_skills:
                    for forbidden_key in (
                        "visibility",
                        "allowed_roles",
                        "required_permissions",
                        "_access_meta",
                    ):
                        self.assertNotIn(forbidden_key, spec)

                # Finance user can upload, create conversation, and run turn on amazon-finance-audit
                fin_up = client.post(
                    "/v1/uploads",
                    headers=h_fin,
                    json={
                        "skill_id": "amazon-finance-audit",
                        "filename": "ledger.csv",
                        "mime_type": "text/csv",
                        "content_base64": base64.b64encode(b"a,b\n1,2\n").decode("ascii"),
                    },
                )
                self.assertEqual(fin_up.status_code, 201)

                fin_conv_res = client.post(
                    "/v1/conversations",
                    headers=h_fin,
                    json={"skill_id": "amazon-finance-audit"},
                )
                self.assertEqual(fin_conv_res.status_code, 201)
                fin_conv_id = fin_conv_res.json()["id"]

                fin_turn = client.post(
                    f"/v1/conversations/{fin_conv_id}/turns",
                    headers=h_fin,
                    json={"message": "核对本月毛利", "inputs": {}, "attachment_ids": []},
                )
                self.assertEqual(fin_turn.status_code, 202)
                with client.stream(
                    "GET", f"/v1/turns/{fin_turn.json()['id']}/events", headers=h_fin
                ) as s:
                    list(s.iter_text())

                # Finance user denied ops-readonly -> 403
                self.assertEqual(
                    client.post(
                        "/v1/conversations", headers=h_fin, json={"skill_id": "ops-readonly"}
                    ).status_code,
                    403,
                )

                # 2. Ops user only sees general-helper; restricted skills return 403 on create & upload
                ops_skills = client.get("/v1/skills", headers=h_ops).json()["skills"]
                self.assertEqual([s["id"] for s in ops_skills], ["general-helper"])

                ops_conv_403 = client.post(
                    "/v1/conversations",
                    headers=h_ops,
                    json={"skill_id": "amazon-finance-audit"},
                )
                self.assertEqual(ops_conv_403.status_code, 403)
                self.assertEqual(ops_conv_403.json()["error"]["code"], "forbidden")
                self.assertEqual(ops_conv_403.json()["error"]["message"], "暂无该技能使用权限")

                ops_up_403 = client.post(
                    "/v1/uploads",
                    headers=h_ops,
                    json={
                        "skill_id": "amazon-finance-audit",
                        "filename": "ledger.csv",
                        "mime_type": "text/csv",
                        "content_base64": base64.b64encode(b"1,2").decode("ascii"),
                    },
                )
                self.assertEqual(ops_up_403.status_code, 403)
                self.assertEqual(ops_up_403.json()["error"]["code"], "forbidden")

                # Unknown skill still returns 404 (not 403)
                self.assertEqual(
                    client.post(
                        "/v1/conversations", headers=h_ops, json={"skill_id": "no-such-skill"}
                    ).status_code,
                    404,
                )

                # 3. Role/permission revocation blocks submitting new turns on an existing conversation
                users[(1, "fin.chen")]["roles"] = ["ops"]
                users[(1, "fin.chen")]["permissions"] = []
                refreshed = client.post(
                    "/v1/auth/refresh", json={"refresh_token": fin_login["refresh_token"]}
                )
                self.assertEqual(refreshed.status_code, 200)
                h_fin_revoked = {"Authorization": f"Bearer {refreshed.json()['access_token']}"}

                revoked_turn = client.post(
                    f"/v1/conversations/{fin_conv_id}/turns",
                    headers=h_fin_revoked,
                    json={"message": "继续执行旧会话", "inputs": {}, "attachment_ids": []},
                )
                self.assertEqual(revoked_turn.status_code, 403)
                self.assertEqual(revoked_turn.json()["error"]["code"], "forbidden")
                self.assertEqual(revoked_turn.json()["error"]["message"], "暂无该技能使用权限")

                # 4. super_admin sees and can invoke all skills
                adm_skills = client.get("/v1/skills", headers=h_adm).json()["skills"]
                self.assertEqual(
                    [s["id"] for s in adm_skills],
                    ["general-helper", "amazon-finance-audit", "ops-readonly"],
                )
                self.assertEqual(
                    client.post(
                        "/v1/conversations", headers=h_adm, json={"skill_id": "amazon-finance-audit"}
                    ).status_code,
                    201,
                )
                self.assertEqual(
                    client.post(
                        "/v1/conversations", headers=h_adm, json={"skill_id": "ops-readonly"}
                    ).status_code,
                    201,
                )
        finally:
            asyncio.run(svc.aclose())

    def test_agent_factory_receives_full_erp_trusted_context_claims(self) -> None:
        captured_claims: list[dict[str, object]] = []
        captured_user_ids: list[str | None] = []

        class _RuntimeInput(BaseModel):
            model_id: str = "glm-5.3"
            reasoning_effort: str = "low"

        pool = ModelPool.from_config({
            "base_url": "http://127.0.0.1:8080/v1",
            "api_key": "synthetic-key",
            "model": "glm-5.3",
        })

        def _build(ctx: RequestContext) -> Agent:
            assert ctx.trusted is not None
            captured_claims.append(dict(ctx.trusted.claims))
            agent = Agent(
                id="amazon-finance-audit",
                name="亚马逊财务排查",
                model=pool.get(ctx.input.model_id, ctx.input.reasoning_effort),
                telemetry=False,
            )

            async def _fake_arun(prompt: str, *, user_id: str | None = None, **kwargs):
                captured_user_ids.append(user_id)

                async def _gen():
                    yield SimpleNamespace(event="RunContent", content="audited")
                    yield SimpleNamespace(event="RunCompleted", content="audited")

                return _gen()

            agent.arun = _fake_arun  # type: ignore[method-assign]
            return agent

        factory = AgentFactory(
            id="amazon-finance-audit",
            name="亚马逊财务排查",
            db=InMemoryDb(),
            factory=_build,
            input_schema=_RuntimeInput,
        )

        svc, _, _ = self._make_auth_service(mode="erp_oauth2")
        app = create_v1_app(
            agents=[factory],
            data_dir=self.tmp_dir,
            auth_service=svc,
        )
        try:
            with TestClient(app) as client:
                fin_at = client.post(
                    "/v1/auth/login",
                    json={"tenant_id": 1, "username": "fin.chen", "password": "fin-password"},
                ).json()["access_token"]
                h_fin = {"Authorization": f"Bearer {fin_at}"}
                conv_id = client.post(
                    "/v1/conversations",
                    headers=h_fin,
                    json={"skill_id": "amazon-finance-audit"},
                ).json()["id"]
                turn_id = client.post(
                    f"/v1/conversations/{conv_id}/turns",
                    headers=h_fin,
                    json={"message": "检查利润", "inputs": {}, "attachment_ids": []},
                ).json()["id"]
                with client.stream("GET", f"/v1/turns/{turn_id}/events", headers=h_fin) as s:
                    list(s.iter_text())

            self.assertEqual(len(captured_claims), 1)
            claims = captured_claims[0]
            self.assertEqual(claims["employee_id"], "t1:u101")
            self.assertEqual(claims["tenant_id"], 1)
            self.assertEqual(claims["tenant_name"], "st")
            self.assertEqual(claims["user_id"], 101)
            self.assertEqual(claims["username"], "fin.chen")
            self.assertEqual(claims["dept_id"], 103)
            self.assertEqual(claims["dept_name"], "财务部")
            self.assertEqual(claims["roles"], ["finance"])
            self.assertEqual(claims["permissions"], ["ai:skill:amazon-finance-audit"])
            self.assertEqual(claims["auth_source"], "erp_oauth2")
            self.assertEqual(captured_user_ids, ["t1:u101"])
        finally:
            asyncio.run(svc.aclose())

    def test_skill_loader_passes_rbac_fields_to_gateway(self) -> None:
        from skill_loader import load_published_skills

        published_root = self.tmp_dir / "published"
        rel = published_root / "fin-only-skill" / "releases" / "1.0.0" / "fin-only-skill"
        (rel / "schemas").mkdir(parents=True)
        (rel / "SKILL.md").write_text(
            "---\nname: fin-only-skill\ndescription: fin\n---\n# 财务专享\n",
            encoding="utf-8",
        )
        (rel / "schemas" / "input.schema.json").write_text(
            json.dumps({"type": "object", "required": [], "properties": {}}),
            encoding="utf-8",
        )
        (rel / "skill.json").write_text(
            json.dumps({
                "schemaVersion": 1,
                "id": "fin-only-skill",
                "title": "财务专享技能",
                "description": "仅财务角色可见",
                "version": "1.0.0",
                "owner": "finance-team",
                "status": "ready",
                "entrypoint": "SKILL.md",
                "execution": {"kind": "instruction"},
                "inputSchema": "schemas/input.schema.json",
                "resources": [],
                "secretRefs": [],
                "interface": {"category": "财务", "attachments": None, "producesArtifacts": False},
                "security": {
                    "egress": "display_only",
                    "visibility": "restricted",
                    "allowed_roles": ["finance"],
                    "required_permissions": ["ai:skill:fin-only-skill"],
                },
            }),
            encoding="utf-8",
        )
        (published_root / "fin-only-skill" / "current").symlink_to(
            "releases/1.0.0/fin-only-skill"
        )

        pool = ModelPool.from_config({
            "base_url": "http://127.0.0.1:8080/v1",
            "api_key": "synthetic-key",
            "model": "glm-5.3",
        })
        factories, metadata = load_published_skills(
            published_root=published_root,
            model_pool=pool,
            db=InMemoryDb(),
            config={},
        )
        self.assertEqual(metadata["fin-only-skill"]["visibility"], "restricted")
        self.assertEqual(metadata["fin-only-skill"]["allowed_roles"], ["finance"])
        self.assertEqual(
            metadata["fin-only-skill"]["required_permissions"], ["ai:skill:fin-only-skill"]
        )

        # No auth.skill_access entry needed: skill_loader metadata drives RBAC fail-closed
        svc, _, _ = self._make_auth_service(mode="erp_oauth2", skill_access={})
        app = create_v1_app(
            agents=factories,
            data_dir=self.tmp_dir / "gw",
            auth_service=svc,
            platform_models=pool.catalog(),
            skill_metadata=metadata,
        )
        try:
            with TestClient(app) as client:
                fin_at = client.post(
                    "/v1/auth/login",
                    json={"tenant_id": 1, "username": "fin.chen", "password": "fin-password"},
                ).json()["access_token"]
                ops_at = client.post(
                    "/v1/auth/login",
                    json={"tenant_id": 1, "username": "ops.lin", "password": "ops-password"},
                ).json()["access_token"]

                h_fin = {"Authorization": f"Bearer {fin_at}"}
                h_ops = {"Authorization": f"Bearer {ops_at}"}

                self.assertEqual(client.get("/v1/skills", headers=h_ops).json()["skills"], [])
                self.assertEqual(
                    client.post(
                        "/v1/conversations", headers=h_ops, json={"skill_id": "fin-only-skill"}
                    ).status_code,
                    403,
                )

                fin_skills = client.get("/v1/skills", headers=h_fin).json()["skills"]
                self.assertEqual([s["id"] for s in fin_skills], ["fin-only-skill"])
                self.assertNotIn("visibility", fin_skills[0])
                self.assertNotIn("allowed_roles", fin_skills[0])
                self.assertNotIn("required_permissions", fin_skills[0])
                self.assertNotIn("_access_meta", fin_skills[0])
                self.assertEqual(
                    client.post(
                        "/v1/conversations", headers=h_fin, json={"skill_id": "fin-only-skill"}
                    ).status_code,
                    201,
                )
        finally:
            asyncio.run(svc.aclose())


def load_tests(loader, standard_tests, pattern):
    """Expose the 10 legacy pytest-style function tests to ``unittest discover`` without duplicating under pytest."""
    suite = _unittest.TestSuite(standard_tests)
    legacy_funcs = [
        (name, obj)
        for name, obj in globals().items()
        if name.startswith("test_") and callable(obj)
    ]

    class _LegacyGatewayFunctionTests(_unittest.TestCase):
        pass

    for fn_name, fn in legacy_funcs:
        takes_tmp_path = "tmp_path" in _inspect.signature(fn).parameters

        def _make_method(target_fn, needs_tmp):
            def _method(self):
                if needs_tmp:
                    with _tempfile.TemporaryDirectory() as tmp_dir:
                        target_fn(Path(tmp_dir))
                else:
                    target_fn()

            _method.__name__ = target_fn.__name__
            return _method

        setattr(_LegacyGatewayFunctionTests, fn_name, _make_method(fn, takes_tmp_path))

    suite.addTests(loader.loadTestsFromTestCase(_LegacyGatewayFunctionTests))
    return suite


if __name__ == "__main__":
    _unittest.main()
