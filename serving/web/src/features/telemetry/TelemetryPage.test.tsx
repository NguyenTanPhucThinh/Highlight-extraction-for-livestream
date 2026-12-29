import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { expect, it, vi } from 'vitest';
import { api } from '../../shared/api/client';
import { health, telemetry } from '../../test/fixtures';
import { TelemetryPage } from './TelemetryPage';

it('shows 7-component health, throughput and cached lag, and refreshes the selected window', async () => {
  const user = userEvent.setup();
  vi.spyOn(api, 'health').mockResolvedValue(health);
  const summary = vi.spyOn(api, 'telemetry').mockImplementation(async minutes => ({
    ...telemetry,
    window_minutes: minutes,
    stage_latency_ms: Object.fromEntries(
      Object.entries(telemetry.stage_latency_ms).map(([k, v]) => [k, { ...v, count: 0 }]),
    ),
  }));

  render(<TelemetryPage />);
  const services = screen.getByRole('region', { name: 'Service health' });
  expect(await within(services).findByText('Degraded')).toBeInTheDocument();
  for (const label of ['PostgreSQL', 'MinIO', 'Kafka', 'Model service', 'Encoder', 'Model2', 'Expansion']) {
    expect(within(services).getByText(label)).toBeInTheDocument();
  }
  expect(await screen.findByText(/Last recorded sample/)).toBeInTheDocument();
  expect(screen.getByText('4.50×')).toBeInTheDocument();
  const chart = screen.getByRole('region', { name: '10-stage latency percentiles' });
  expect(within(chart).getByText('No stage samples in this window.')).toBeInTheDocument();

  await user.click(screen.getByRole('checkbox', { name: /Auto-refresh/ }));
  await user.selectOptions(screen.getByRole('combobox', { name: 'Window' }), '15');
  expect(summary).toHaveBeenLastCalledWith(15, expect.any(AbortSignal));

  summary.mockRejectedValueOnce(new Error('Metrics offline'));
  await user.click(screen.getByRole('button', { name: 'Refresh' }));
  expect(await screen.findByRole('alert')).toHaveTextContent('Metrics offline');
  expect(within(services).getByText('Degraded')).toBeInTheDocument();

  await user.click(screen.getByRole('button', { name: 'Refresh' }));
  await waitFor(() => expect(screen.queryByRole('alert')).not.toBeInTheDocument());
});
