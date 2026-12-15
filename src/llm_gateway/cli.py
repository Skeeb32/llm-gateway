import argparse
import asyncio

from .config import Settings
from .runtime import Runtime


async def run() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("command", choices=["recover", "resolve", "admin", "metrics"])
    p.add_argument("--attempt")
    p.add_argument("--cost", type=int)
    p.add_argument("--prompt", type=int)
    p.add_argument("--completion", type=int)
    args = p.parse_args()
    s = Settings(**{})
    if args.command in ("admin", "metrics"):
        if not s.demo:
            p.error("only available for fixtures")
        print(s.digest("fixture-" + args.command))
        return
    rt = Runtime(s)
    try:
        if args.command == "recover":
            print(await rt.db.recover(900))
        else:
            if not args.attempt or None in [args.cost, args.prompt, args.completion]:
                p.error("supply attempt, cost, prompt and completion")
            await rt.db.settle(
                args.attempt,
                args.cost,
                args.prompt,
                args.completion,
                "resolved",
                0,
                operation_id="operator:" + args.attempt,
            )
    finally:
        await rt.close()


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
