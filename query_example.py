from prismaSync.prisma_sync_worker import run_influx_postgres_sync_worker


def main():
    try:
        run_influx_postgres_sync_worker(stop_event=None, interval_seconds=10.0)
    except KeyboardInterrupt:
        print("\n[INFO] KeyboardInterrupt received, stopping sync worker...")


if __name__ == "__main__":
    main()
