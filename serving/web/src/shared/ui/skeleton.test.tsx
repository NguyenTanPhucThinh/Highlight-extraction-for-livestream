import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import {
  CardGridSkeleton,
  DetailPageSkeleton,
  FunnelSkeleton,
  Skeleton,
  TableRowsSkeleton,
  WaterfallSkeleton,
} from './skeleton';

describe('Skeleton primitives', () => {
  it('renders Skeleton with animate-pulse and aria-hidden', () => {
    const { container } = render(<Skeleton className="h-4 w-24" />);
    const el = container.firstElementChild;
    expect(el).not.toBeNull();
    expect(el).toHaveAttribute('aria-hidden', 'true');
    expect(el!.className).toContain('animate-pulse');
  });

  it('renders TableRowsSkeleton in standalone block mode and inline tbody tr mode', () => {
    const { rerender } = render(<TableRowsSkeleton rows={3} columns={4} label="Loading sessions..." />);
    const block = screen.getByRole('status', { name: 'Loading sessions...' });
    expect(block).toBeInTheDocument();
    expect(block.querySelectorAll('.animate-pulse').length).toBeGreaterThanOrEqual(12);

    rerender(
      <table>
        <tbody>
          <TableRowsSkeleton asTableRows rows={2} columns={5} label="Loading more sessions..." />
        </tbody>
      </table>,
    );
    const statusNode = screen.getByRole('status', { name: 'Loading more sessions...' });
    expect(statusNode.closest('tr')).not.toBeNull();
    expect(screen.getAllByRole('row')).toHaveLength(2);
  });

  it('renders CardGridSkeleton, FunnelSkeleton, WaterfallSkeleton, and DetailPageSkeleton with role="status"', () => {
    render(
      <>
        <CardGridSkeleton cards={4} label="Loading cards..." />
        <FunnelSkeleton stages={7} label="Loading funnel..." />
        <WaterfallSkeleton rows={5} label="Loading waterfall..." />
        <DetailPageSkeleton label="Loading session details..." />
      </>,
    );

    expect(screen.getByRole('status', { name: 'Loading cards...' })).toBeInTheDocument();
    expect(screen.getByRole('status', { name: 'Loading funnel...' })).toBeInTheDocument();
    expect(screen.getByRole('status', { name: 'Loading waterfall...' })).toBeInTheDocument();
    expect(screen.getByRole('status', { name: 'Loading session details...' })).toBeInTheDocument();
  });
});
