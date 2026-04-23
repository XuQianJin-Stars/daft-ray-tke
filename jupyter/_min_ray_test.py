import os
os.environ["PYTHONWARNINGS"] = "ignore::DeprecationWarning"

import ray

if ray.is_initialized():
    ray.shutdown()

ray.init("ray://114.132.197.74:10001")
print("cluster resources:", ray.cluster_resources())

@ray.remote
def hello():
    import socket, sys
    return {"host": socket.gethostname(), "py": sys.version.split()[0]}

print("remote:", ray.get(hello.remote()))
ray.shutdown()
print("done")
