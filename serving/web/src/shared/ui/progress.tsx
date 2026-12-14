import type { ComponentProps } from 'react';
import { cn } from '../lib/utils';

export function Progress({ className, ...props }: ComponentProps<'progress'>) {
  return <progress className={cn('block h-2 w-full overflow-hidden rounded-full bg-slate-100 [&::-webkit-progress-bar]:bg-slate-100 [&::-webkit-progress-value]:rounded-full [&::-webkit-progress-value]:bg-accent [&::-moz-progress-bar]:bg-accent', className)} max={100} {...props} />;
}
