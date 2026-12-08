import sys, os
print("EXE", sys.executable)
print("SHIM", os.environ.get("PIPEDPEER_SHIM"), os.environ.get("PIPEDPEER_RESPECT_POOL_SIZE"))
print("MODS", [m for m in sys.modules if "pipedpeer" in m])
