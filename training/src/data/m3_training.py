"""Shared in-memory M3 training loop for synthetic smoke and real token inputs."""
from __future__ import annotations

import torch
from torch import nn


class HighlightClassifier(nn.Module):
    """Mask-mean pooled RoBERTa with a binary head and explicit freeze policy."""

    def __init__(self, encoder, mode: str):
        super().__init__()
        self.encoder = encoder
        self.mode = mode
        for parameter in encoder.parameters():
            parameter.requires_grad_(mode == 'full')
        if mode == 'last':
            for parameter in encoder.encoder.layer[-1].parameters():
                parameter.requires_grad_(True)
        self.dropout = nn.Dropout(0.1)
        self.classifier = nn.Linear(encoder.config.hidden_size, 1)

    def train(self, mode: bool = True):
        super().train(mode)
        if mode and self.mode != 'full':
            # Frozen modules must not inject dropout noise into head training.
            self.encoder.eval()
            if self.mode == 'last':
                self.encoder.encoder.layer[-1].train()
        return self

    def forward(self, input_ids, attention_mask):
        hidden = self.encoder(input_ids=input_ids,
                              attention_mask=attention_mask).last_hidden_state
        mask = attention_mask.unsqueeze(-1).to(hidden.dtype)
        pooled = (hidden * mask).sum(dim=1) / mask.sum(dim=1).clamp_min(1)
        return self.classifier(self.dropout(pooled)).squeeze(-1)


def _validate(inputs, labels, name):
    if set(inputs) != {'input_ids', 'attention_mask'}:
        raise ValueError(f'{name} inputs require input_ids and attention_mask only')
    ids, mask = inputs['input_ids'], inputs['attention_mask']
    if any(not isinstance(t, torch.Tensor) or t.dtype != torch.long
           or t.device.type != 'cpu' or t.ndim != 2 for t in (ids, mask)):
        raise ValueError(f'{name} inputs must be rank-two CPU long tensors')
    if ids.shape != mask.shape or ids.shape[0] != len(labels) or not len(labels):
        raise ValueError(f'{name} input/label shapes must match and be nonempty')
    if any(label not in (0, 1) for label in labels):
        raise ValueError(f'{name} labels must be binary')
    if not torch.all((mask == 0) | (mask == 1)) or not torch.all(mask.sum(1) > 0):
        raise ValueError(f'{name} attention masks must be binary with nonempty rows')


def _evaluate(model, inputs, labels, batch_size, device):
    model.eval()
    loss_sum, scores = 0.0, []
    with torch.no_grad():
        for start in range(0, len(labels), batch_size):
            batch = {key: value[start:start + batch_size].to(device)
                     for key, value in inputs.items()}
            logits = model(**batch)
            target = torch.tensor(labels[start:start + batch_size],
                                  dtype=torch.float32, device=device)
            # Validation is always ordinary BCE, never class-reweighted.
            loss_sum += nn.functional.binary_cross_entropy_with_logits(
                logits, target, reduction='sum').item()
            scores.extend(logits.sigmoid().cpu().tolist())
    return loss_sum / len(labels), scores


def train(encoder, train_inputs, train_labels, val_inputs, val_labels, *,
          mode='head', epochs=3, batch_size=8, seed=363, device='cpu',
          balanced=False):
    """Fit a binary classifier and restore the best validation-BCE checkpoint.

    ``head`` freezes the backbone, ``last`` trains only its last block, and
    ``full`` trains all backbone parameters. The supplied encoder is updated
    in place. Checkpoints are detached CPU clones held only in memory.
    Validation labels are used only for BCE monitoring and early stopping.
    Returned model is in evaluation mode on the requested device.
    """
    if mode not in ('head', 'last', 'full'):
        raise ValueError('mode must be head, last, or full')
    if epochs < 1 or batch_size < 1:
        raise ValueError('epochs and batch_size must be positive')
    _validate(train_inputs, train_labels, 'train')
    _validate(val_inputs, val_labels, 'validation')
    positives = sum(train_labels)
    if balanced and positives in (0, len(train_labels)):
        raise ValueError('balanced training requires both training classes')

    torch.manual_seed(seed)
    model = HighlightClassifier(encoder, mode).to(device)
    groups = [{'params': model.classifier.parameters(), 'lr': 1e-3}]
    backbone = [p for p in encoder.parameters() if p.requires_grad]
    if backbone:
        groups.append({'params': backbone, 'lr': 2e-5})
    optimizer = torch.optim.AdamW(groups, weight_decay=0.01)
    pos_weight = (torch.tensor((len(train_labels) - positives) / positives,
                              dtype=torch.float32, device=device)
                  if balanced else None)
    criterion = nn.BCEWithLogitsLoss(pos_weight=pos_weight)
    generator = torch.Generator().manual_seed(seed)
    targets = torch.tensor(train_labels, dtype=torch.float32)
    history, best_state = [], None
    best_loss, stale = float('inf'), 0
    for epoch in range(1, epochs + 1):
        model.train()
        order = torch.randperm(len(train_labels), generator=generator)
        loss_sum = 0.0
        for indices in order.split(batch_size):
            batch = {key: value[indices].to(device)
                     for key, value in train_inputs.items()}
            optimizer.zero_grad(set_to_none=True)
            loss = criterion(model(**batch), targets[indices].to(device))
            loss.backward()
            optimizer.step()
            loss_sum += loss.item() * len(indices)
        val_loss, _ = _evaluate(model, val_inputs, val_labels, batch_size, device)
        history.append(dict(epoch=epoch, train_loss=loss_sum / len(train_labels),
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
    _, scores = _evaluate(model, val_inputs, val_labels, batch_size, device)
    return model, scores, history
