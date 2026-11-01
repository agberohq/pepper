# The header at the top of the file is the whole manifest. Pepper reads it
# without importing or running the script.
#
# Note: no pepper:groups line here — a capability in a group no worker serves
# is registered fine but never boots. Keep the default group until you are also
# configuring workers per group.
# pepper:name = text.greet
# pepper:version = 1.0.0
# pepper:description = Greet someone by name


def setup(config):
    """Called once per worker. `config` is the capability's Config map."""
    pass


def run(inputs):
    who = inputs.get("who", "world")
    return {"text": "hello, " + who}
