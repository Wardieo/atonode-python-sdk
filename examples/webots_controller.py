"""Install exprts-ai into Webots' Python environment before using this controller."""

from controller import Robot  # Webots supplies this module.

from exprts_ai import ConfigurationError, ExprtsClient

robot = Robot()
timestep = int(robot.getBasicTimeStep())
client = None
try:
    try:
        client = ExprtsClient(integration="webots").start()
    except ConfigurationError:
        print("Exprts is not configured; local simulation continues.")
    while robot.step(timestep) != -1:
        # Retain your movement, device access and safety logic here.
        # Cloud requests run only on the SDK's background thread.
        pass
finally:
    if client is not None:
        client.stop()
