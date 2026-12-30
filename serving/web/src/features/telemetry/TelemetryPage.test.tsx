import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { expect, it, vi } from 'vitest';
import { api } from '../../shared/api/client';
import { health, telemetry } from '../../test/fixtures';
import { TelemetryPage } from './TelemetryPage';

it('shows 7-component health, split ms/s latency charts, throughput scope, explicit lag reason, and refreshes window', async () => {
  const user = userEvent.setup();
  vi.spyOn(api, 'health').mockResolvedValue(health);
  const summary = vi.spyOn(api, 'telemetry').mockImplementation(async minutes => ({
    ...telemetry,
    window_minutes: minutes,
    kafka_consumer_lag: null,
    kafka_lag_source: 'unavailable',
    kafka_lag_reason: 'Broker probe unavailable and no recent Spark checkpoint or microbatch lag recorded.',
    stage_latency_ms: Object.fromEntries(
      Object.entries(telemetry.stage_latency_ms).map(([k, v]) => [k, { ...v, count: 0 }]),
    ),
    stage_latency_groups: {
      per_stage_ms: Object.fromEntries(
        Object.entries(telemetry.stage_latency_groups!.per_stage_ms).map(([k, v]) => [k, { ...v, count: 0 }]),
      ),
      end_to_end_ms: Object.fromEntries(
        Object.entries(telemetry.stage_latency_groups!.end_to_end_ms).map(([k, v]) => [k, { ...v, count: 0 }]),
      ),
    },
  }));

  render(<TelemetryPage />);
  const services = screen.getByRole('region', { name: 'Service health' });
  expect(await within(services).findByText('Degraded')).toBeInTheDocument();
  for (const label of ['PostgreSQL', 'MinIO', 'Kafka', 'Model service', 'Encoder', 'Model2', 'Expansion']) {
    expect(within(services).getByText(label)).toBeInTheDocument();
  }

  const lagGauge = await screen.findByTestId('kafka-lag-gauge');
  expect(lagGauge).toHaveTextContent('Unavailable');
  expect(lagGauge).toHaveTextContent('Broker probe unavailable and no recent Spark checkpoint or microbatch lag recorded.');
  expect(lagGauge).not.toHaveTextContent(/\bN\/A\b/);

  const throughputCard = screen.getByTestId('throughput-explanation-card');
  expect(throughputCard).toHaveTextContent('4.50 live min / wall min');
  expect(throughputCard).toHaveTextContent('1 active / 3 completed sessions');
  expect(throughputCard).toHaveTextContent('within the 60-minute window');

  const perStageChart = screen.getByTestId('per-stage-latency-chart');
  expect(within(perStageChart).getByText('Per-stage processing latency (ms)')).toBeInTheDocument();
  expect(within(perStageChart).getByText('No per-stage samples in this window.')).toBeInTheDocument();

  const e2eChart = screen.getByTestId('e2e-latency-chart');
  expect(within(e2eChart).getByText('End-to-end pipeline latency (s)')).toBeInTheDocument();
  expect(within(e2eChart).getByText('No end-to-end samples in this window.')).toBeInTheDocument();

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
