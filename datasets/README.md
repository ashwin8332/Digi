# Other datasets

Put each extra dataset in its own folder here, with the same three files as `data/`:

    datasets/<name>/kpi_5min.csv
    datasets/<name>/cells.csv
    datasets/<name>/maintenance.csv

Or upload them on the live page (`/live`). The feed start date and the vendors that
send PRB as a 0-1 ratio are detected from the data, so nothing needs configuring.

Try it with a ready-made second dataset (dates moved to March 2027, PRB units swapped):

    python -m noc.make_sample
    python -m noc.pipeline --data datasets/march-swapped --out out/datasets/march-swapped

The folders are ignored by git because they are large.
