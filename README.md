# Distributed Node-Group Simulation with Raft Re-Election

## Build / Setup

Requires Python 3.8+.

```bash
# from the distributed-sim/ folder
python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

`matplotlib` (and a GUI backend, e.g. PyQt5) are only needed for the live view.
Without them the program runs headless automatically. Use `--no-viz` to force
headless.

## Run

```bash
python main.py inputs/input1.txt                                   # live view
python main.py inputs/input1.txt --step 0.5 --range 20 --max-steps 300
python main.py inputs/input2.txt --no-viz --output run.txt --seed 42
```

The visualization window stays on the final frame when the run ends — close it
to exit. Stops when all nodes die or `--max-steps` is reached.

## Options

| Argument | Default | Meaning |
|---|---|---|
| `input_file` (positional) | — | path to the triplet input file (required) |
| `--step` | `1.0` | real seconds paused per step (live-view pacing) |
| `--range` | `20` | communication / grouping / heartbeat radius |
| `--max-steps` | `500` | maximum simulation steps |
| `--output` | `simulation_log.txt` | log file path |
| `--heartbeat-interval` | `2` | steps between leader heartbeats |
| `--election-timeout-min` / `--election-timeout-max` | `3` / `6` | randomized election timeout bounds (steps) |
| `--seed` | none | random seed for reproducible runs |
| `--no-viz` | off | run headless (logging only) |

## Input format

A text file of `(x, y, initial_energy)` triplets; ids are assigned 0,1,2,… in
order. Two samples are in `inputs/`.

```
(2,3,345),(12,45,234),(35,45,533),(1,38,234),(4,5,50)
```

## Output

A full per-step log (timestamp, step, actions, groups, node states) is written
to `--output` and mirrored to the console.
