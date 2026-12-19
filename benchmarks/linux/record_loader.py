"""Record two epochs of dataset accesses, without recording paths or data.

Run with: uv run --no-project --python 3.13 --with torch==2.9.1 --with numpy record_loader.py
"""
import json

import torch
from torch.utils.data import DataLoader, Dataset


class Recorder(Dataset):
    def __init__(self):
        self.accesses = []

    def __len__(self):
        return 97

    def __getitem__(self, index):
        self.accesses.append(index)
        return index


def main():
    source = Recorder()
    loader = DataLoader(source, batch_size=16, shuffle=True, drop_last=True,
                        num_workers=0, generator=torch.Generator().manual_seed(1215))
    epochs = []
    for _ in range(2):
        source.accesses.clear()
        delivered = [i for batch in loader for i in batch.tolist()]
        if delivered != source.accesses or len(set(delivered)) != 96 or len(delivered) != 96:
            raise ValueError("unexpected loader accesses")
        epochs.append(delivered)
    print(json.dumps(epochs))


if __name__ == "__main__":
    main()
