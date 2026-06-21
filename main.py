"""Entry point: parse CLI args, wire everything together, run the main loop.

Examples:
    python main.py inputs/input1.txt
    python main.py inputs/input1.txt --step 0.5 --range 20 --max-steps 300
    python main.py inputs/input1.txt --no-viz --output run1.txt --seed 42
"""

import argparse
import random

from input_parser import parse_nodes
from logger import SimulationLogger
from simulator import Simulator


def parse_args():
    p = argparse.ArgumentParser(
        description="Distributed node-group simulation with simplified Raft "
                    "re-election (single-threaded, tick-based).")
    p.add_argument("input_file", help="path to the triplet input file")
    p.add_argument("--step", type=float, default=1.0,
                   help="step size: real seconds paused per step (default 1.0)")
    p.add_argument("--range", type=float, default=20.0,
                   help="communication / grouping / heartbeat radius (default 20)")
    p.add_argument("--max-steps", type=int, default=500,
                   help="maximum simulation steps (default 500)")
    p.add_argument("--output", type=str, default="simulation_log.txt",
                   help="log file path (default simulation_log.txt)")
    p.add_argument("--heartbeat-interval", type=int, default=2,
                   help="steps between leader heartbeats (default 2)")
    p.add_argument("--election-timeout-min", type=int, default=3,
                   help="min randomized election timeout in steps (default 3)")
    p.add_argument("--election-timeout-max", type=int, default=6,
                   help="max randomized election timeout in steps (default 6)")
    p.add_argument("--seed", type=int, default=None,
                   help="random seed for reproducible runs")
    p.add_argument("--no-viz", action="store_true",
                   help="run headless (logging only, no Matplotlib view)")
    return p.parse_args()


def main():
    args = parse_args()
    rng = random.Random(args.seed)

    nodes = parse_nodes(
        args.input_file,
        comm_range=args.range,
        heartbeat_interval=args.heartbeat_interval,
        et_min=args.election_timeout_min,
        et_max=args.election_timeout_max,
        rng=rng,
    )

    logger = SimulationLogger(args.output, to_console=True)

    visualizer = None
    if not args.no_viz:
        try:
            from visualizer import Visualizer
            visualizer = Visualizer(args.range, args.step)
        except Exception as e:  # matplotlib missing / no display -> fall back
            logger.log(f"[warn] visualization disabled ({e}); running headless.")
            visualizer = None

    sim = Simulator(nodes, args.range, args.max_steps, logger)
    try:
        sim.run(visualizer=visualizer)
    except KeyboardInterrupt:
        logger.log("\n[interrupted by user]")
    finally:
        if visualizer is not None:
            visualizer.finish()
            visualizer.close()
        logger.close()


if __name__ == "__main__":
    main()
