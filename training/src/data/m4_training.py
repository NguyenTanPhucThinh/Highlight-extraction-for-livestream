"""In-memory frozen-embedding BiGRU training, isolated at run boundaries."""
from __future__ import annotations

import torch
from torch import nn
from torch.nn.utils.rnn import pack_padded_sequence, pad_packed_sequence


class HighlightBiGRU(nn.Module):
    """Predict one logit per segment; lengths exclude padded recurrent steps."""

    def __init__(self, embedding_dim):
        super().__init__()
        self.gru = nn.GRU(embedding_dim, 64, num_layers=1,
                          batch_first=True, bidirectional=True)
        self.dropout = nn.Dropout(0.2)
        self.classifier = nn.Linear(128, 1)

    def forward(self, embeddings, lengths):
        packed = pack_padded_sequence(embeddings.detach(), lengths.cpu(),
                                      batch_first=True, enforce_sorted=False)
        hidden, _ = self.gru(packed)
        hidden, _ = pad_packed_sequence(hidden, batch_first=True,
                                       total_length=embeddings.shape[1])
        return self.classifier(self.dropout(hidden)).squeeze(-1)


def _validate(runs, name, embedding_dim=None):
    if not runs:
        raise ValueError(f'{name} runs must be nonempty')
    labeled = 0
    for embeddings, labels in runs:
        if (not isinstance(embeddings, torch.Tensor)
                or embeddings.device.type != 'cpu'
                or embeddings.dtype != torch.float32 or embeddings.ndim != 2):
            raise ValueError(f'{name} embeddings must be rank-two CPU float32 tensors')
        if (not isinstance(labels, torch.Tensor) or labels.device.type != 'cpu'
                or labels.dtype != torch.long or labels.ndim != 1):
            raise ValueError(f'{name} labels must be rank-one CPU long tensors')
        if not len(labels) or len(embeddings) != len(labels) or embeddings.shape[1] < 1:
            raise ValueError(f'{name} runs must have matching nonempty shapes')
        if embedding_dim is None:
            embedding_dim = embeddings.shape[1]
        if embeddings.shape[1] != embedding_dim or not torch.isfinite(embeddings).all():
            raise ValueError(f'{name} embeddings must be finite with a common dimension')
        if not torch.all((labels == -2) | (labels == -1) | (labels == 0) | (labels == 1)):
            raise ValueError(f'{name} labels must be -2, -1, 0 or 1')
        labeled += int((labels >= 0).sum())
    if not labeled:
        raise ValueError(f'{name} requires at least one labeled segment')
    return embedding_dim


def _windows(runs, window, stride, labeled_only=False):
    """Return (run, start, end, inverse coverage) without crossing runs.

    Stop after the first window reaching a run's end, retaining its short tail.
    Coverage is per unique segment, not per label class or minibatch.
    """
    windows = []
    for run_index, (_, labels) in enumerate(runs):
        spans = []
        coverage = torch.zeros(len(labels), dtype=torch.float32)
        for start in range(0, len(labels), stride):
            end = min(start + window, len(labels))
            spans.append((start, end))
            coverage[start:end] += 1
            if end == len(labels):
                break
        for start, end in spans:
            if labeled_only and not (labels[start:end] >= 0).any():
                continue
            weights = (labels[start:end] >= 0).float() / coverage[start:end]
            windows.append((run_index, start, end, weights))
    return windows


def _batch(runs, windows, device):
    lengths = torch.tensor([end - start for _, start, end, _ in windows])
    size = int(lengths.max())
    embeddings = torch.zeros(len(windows), size, runs[0][0].shape[1])
    targets = torch.zeros(len(windows), size)
    weights = torch.zeros(len(windows), size)
    for row, (run_index, start, end, weight) in enumerate(windows):
        length = end - start
        x, y = runs[run_index]
        embeddings[row, :length] = x[start:end].detach()
        targets[row, :length] = y[start:end].clamp_min(0)
        weights[row, :length] = weight
    return embeddings.to(device), lengths, targets.to(device), weights.to(device)


def _evaluate(model, runs, windows, device):
    model.eval()
    sums = [torch.zeros(len(labels), dtype=torch.float64) for _, labels in runs]
    counts = [torch.zeros(len(labels), dtype=torch.float64) for _, labels in runs]
    with torch.no_grad():
        for start in range(0, len(windows), 8):
            batch_windows = windows[start:start + 8]
            x, lengths, _, _ = _batch(runs, batch_windows, device)
            probabilities = model(x, lengths).sigmoid().cpu().double()
            for row, (run_index, begin, end, _) in enumerate(batch_windows):
                sums[run_index][begin:end] += probabilities[row, :end - begin]
                counts[run_index][begin:end] += 1
    scores = torch.cat([total / count for total, count in zip(sums, counts)])
    labels = torch.cat([labels for _, labels in runs])
    mask = labels >= 0
    # Average probabilities first, then score each unique labeled segment once.
    loss = nn.functional.binary_cross_entropy(scores[mask], labels[mask].double())
    return loss.item(), scores.tolist()


def train(train_runs, val_runs, *, window=16, stride=8, balanced=False,
          device='cpu', seed=363, epochs=10, fixed_epochs=False):
    """Fit detached embeddings and restore the best unique validation BCE.

    Runs are (CPU float32 [N,D], CPU long [N]) pairs, already separated by
    live/context. Labels -1 and -2 are context only. Returned probabilities
    include every validation segment in concatenated run order. History holds
    epoch/train_loss/val_loss; early stopping has patience two. Class balancing
    uses only unique training labels. The returned model is in evaluation mode.
    """
    if (not isinstance(window, int) or not isinstance(stride, int)
            or not 1 <= stride <= window or not isinstance(epochs, int) or epochs < 1):
        raise ValueError('require positive epochs and 1 <= stride <= window')
    train_runs, val_runs = list(train_runs), list(val_runs)
    dimension = _validate(train_runs, 'train')
    _validate(val_runs, 'validation', dimension)
    labels = torch.cat([labels for _, labels in train_runs])
    positives, negatives = int((labels == 1).sum()), int((labels == 0).sum())
    if balanced and (not positives or not negatives):
        raise ValueError('balanced training requires both training classes')
    torch.manual_seed(seed)
    torch.use_deterministic_algorithms(True)
    model = HighlightBiGRU(dimension).to(device)
    optimizer = torch.optim.AdamW(model.parameters(), lr=0.001, weight_decay=0.01)
    pos_weight = (torch.tensor(negatives / positives, device=device)
                  if balanced else None)
    train_windows = _windows(train_runs, window, stride, labeled_only=True)
    val_windows = _windows(val_runs, window, stride)
    generator = torch.Generator().manual_seed(seed)
    history, best_state = [], None
    best_loss, stale = float('inf'), 0
    for epoch in range(1, epochs + 1):
        model.train()
        order = torch.randperm(len(train_windows), generator=generator).tolist()
        loss_sum, weight_sum = 0.0, 0.0
        for start in range(0, len(order), 8):
            windows = [train_windows[index] for index in order[start:start + 8]]
            x, lengths, targets, weights = _batch(train_runs, windows, device)
            optimizer.zero_grad(set_to_none=True)
            losses = nn.functional.binary_cross_entropy_with_logits(
                model(x, lengths), targets, reduction='none', pos_weight=pos_weight)
            numerator = (losses * weights).sum()
            denominator = weights.sum()
            (numerator / denominator).backward()
            optimizer.step()
            loss_sum += numerator.item()
            weight_sum += denominator.item()
        if epoch < epochs and fixed_epochs:
            history.append(dict(epoch=epoch, train_loss=loss_sum / weight_sum, val_loss=None))
            continue
        val_loss, scores = _evaluate(model, val_runs, val_windows, device)
        if fixed_epochs:
            history.append(dict(epoch=epoch, train_loss=loss_sum / weight_sum, val_loss=val_loss))
            return model, scores, history
        history.append(dict(epoch=epoch, train_loss=loss_sum / weight_sum,
                            val_loss=val_loss))
        if val_loss < best_loss:
            best_loss, stale = val_loss, 0
            best_state = {key: value.detach().cpu().clone()
                          for key, value in model.state_dict().items()}
        else:
            stale += 1
            if stale >= 2:
                break
    if best_state is None:
        raise RuntimeError('No finite validation checkpoint was produced')
    model.load_state_dict(best_state)
    _, scores = _evaluate(model, val_runs, val_windows, device)
    return model, scores, history
