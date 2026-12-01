import pytest

from owl.user_store import UserStore


def test_users_conversations_memory_and_admin(tmp_path):
    store = UserStore(tmp_path / "users.db")

    admin = store.register("admin_user", "strong-pass-1")
    member = store.register("normal_user", "strong-pass-2")
    assert admin["role"] == "admin"
    assert member["role"] == "user"
    assert store.authenticate("normal_user", "strong-pass-2")["id"] == member["id"]

    conversation_id = store.create_conversation(member["id"], "测试多轮会话", "run_qwen")
    store.add_message(conversation_id, member["id"], "user", "我叫小林")
    store.add_message(conversation_id, member["id"], "assistant", "你好，小林", 12)
    store.add_message(conversation_id, member["id"], "user", "我叫什么？")

    messages = store.get_messages(conversation_id, member["id"])
    assert [item["content"] for item in messages] == ["我叫小林", "你好，小林", "我叫什么？"]
    assert store.list_conversations(member["id"])[0]["id"] == conversation_id

    with pytest.raises(PermissionError):
        store.get_messages(conversation_id, admin["id"])
    with pytest.raises(PermissionError):
        store.admin_overview(member)

    rows, summary = store.admin_overview(admin)
    assert len(rows) == 2
    assert "Tokens" in summary

    store.set_user_active(admin, "normal_user", False)
    with pytest.raises(ValueError):
        store.authenticate("normal_user", "strong-pass-2")


def test_registration_and_password_validation(tmp_path):
    store = UserStore(tmp_path / "users.db")
    with pytest.raises(ValueError):
        store.register("x", "strong-pass-1")
    with pytest.raises(ValueError):
        store.register("valid_user", "short")

    store.register("valid_user", "strong-pass-1")
    with pytest.raises(ValueError):
        store.register("VALID_USER", "strong-pass-2")
    with pytest.raises(ValueError):
        store.authenticate("valid_user", "wrong-password")
