import { Slot } from '@radix-ui/react-slot';
import { cva, type VariantProps } from 'class-variance-authority';
import type { ComponentProps } from 'react';
import { cn } from '../lib/utils';

const styles = cva('inline-flex min-h-11 shrink-0 items-center justify-center gap-2 rounded-lg px-3 text-sm font-semibold transition-colors disabled:pointer-events-none disabled:opacity-50', {
  variants: { variant: {
    primary: 'bg-accent text-white hover:bg-blue-700',
    outline: 'border border-line bg-surface hover:bg-slate-50',
    ghost: 'text-muted hover:bg-slate-100 hover:text-ink',
    danger: 'text-red-700 hover:bg-red-50',
  } }, defaultVariants: { variant: 'primary' },
});

export function Button({ asChild, variant, className, ...props }: ComponentProps<'button'> & VariantProps<typeof styles> & { asChild?: boolean }) {
  const Element = asChild ? Slot : 'button';
  return <Element className={cn(styles({ variant }), className)} {...props} />;
}
