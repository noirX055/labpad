"""
Multi-process runner to launch all 12 Backend Microservices + API Gateway locally on Windows/Linux
without requiring Docker Desktop to be running.
"""
import subprocess
import sys
import time
from typing import List, Tuple

SERVICES: List[Tuple[str, str, int]] = [
    ("auth-service", "services/auth-service/src/main.py", 8001),
    ("user-service", "services/user-service/src/main.py", 8002),
    ("catalog-service", "services/catalog-service/src/main.py", 8003),
    ("inventory-service", "services/inventory-service/src/main.py", 8004),
    ("cart-service", "services/cart-service/src/main.py", 8005),
    ("pricing-service", "services/pricing-service/src/main.py", 8006),
    ("order-service", "services/order-service/src/main.py", 8007),
    ("payment-service", "services/payment-service/src/main.py", 8008),
    ("delivery-service", "services/delivery-service/src/main.py", 8009),
    ("review-service", "services/review-service/src/main.py", 8010),
    ("notification-service", "services/notification-service/src/main.py", 8011),
    ("ai-assistant-service", "services/ai-assistant-service/src/main.py", 8012),
    ("api-gateway", "gateway/src/main.py", 8000),
]


def main() -> None:
    processes: List[subprocess.Popen] = []
    print("=" * 78)
    print(" Launching 12 Backend Microservices + API Gateway (Ports 8000..8012)")
    print("=" * 78)

    try:
        for name, script_path, port in SERVICES:
            app_dir = script_path.rsplit("/src/main.py", 1)[0]
            cmd = [
                sys.executable,
                "-m",
                "uvicorn",
                "src.main:app",
                "--app-dir",
                app_dir,
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--log-level",
                "warning",
            ]
            proc = subprocess.Popen(cmd)
            processes.append(proc)
            print(f" [+] Started {name:<22} -> http://127.0.0.1:{port} (Swagger: /docs)")

        print("=" * 78)
        print(" All 12 microservices + API Gateway are running!")
        print(" -> Interactive Dashboard: http://127.0.0.1:8000/")
        print(" -> API Gateway Swagger:   http://127.0.0.1:8000/docs")
        print(" Press Ctrl+C to stop all services.")
        print("=" * 78)

        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopping all microservices...")
        for proc in processes:
            proc.terminate()


if __name__ == "__main__":
    main()
