import pytest

from durable_flow.registry import Registry, RegistryError


def test_register_and_look_up_by_name():
    reg = Registry()

    @reg.activity()
    async def send_email(arg):
        return arg

    @reg.workflow(name="onboarding")
    async def onboard(ctx, arg):
        return arg

    assert reg.get_workflow("onboarding") is onboard
    assert reg.activity_name(send_email) == "send_email"
    assert reg.activity_name("send_email") == "send_email"


def test_duplicate_and_unknown_names_are_errors():
    reg = Registry()

    @reg.activity()
    async def a(arg):
        return arg

    with pytest.raises(RegistryError):
        reg.activity(name="a")(a)
    with pytest.raises(RegistryError):
        reg.get_workflow("missing")
    with pytest.raises(RegistryError):
        reg.activity_name("missing")
