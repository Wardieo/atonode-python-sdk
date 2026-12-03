"""Install atonode_sdk into Webots' Python environment before using this controller."""

from controller import Robot  # Webots supplies this module.

from atonode import AtonodeClient, ConfigurationError

robot = Robot()
timestep = int(robot.getBasicTimeStep())
client = None
try:
    try:
        client = AtonodeClient(integration="webots").start()
    except ConfigurationError:
        print("Atonode is not configured; local simulation continues.")
    while robot.step(timestep) != -1:
        # Retain your movement, device access and safety logic here.
        # Cloud requests run only on the SDK's background thread.
        pass
finally:
    if client is not None:
        client.stop()
