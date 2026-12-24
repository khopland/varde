import { useState } from 'react';
import { Check, Copy } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { useCapabilities } from '@/lib/use-capabilities';
import { cn, tryFormatJson } from '@/lib/utils';

export function JsonCodeBlock({
  value,
  emptyLabel = 'Empty',
  maxHeight = 'max-h-72',
  className,
}: {
  value: string | null | undefined;
  emptyLabel?: string;
  maxHeight?: string;
  className?: string;
}) {
  const [copied, setCopied] = useState(false);
  const hidden = useCapabilities().data?.seesPayloads === false;

  if (!value) {
    return (
      <div className="rounded-md border border-dashed border-border px-3 py-2 text-xs text-muted-foreground">
        {hidden ? 'Not shown to you' : emptyLabel}
      </div>
    );
  }

  const { formatted } = tryFormatJson(value);

  const handleCopy = () => {
    void navigator.clipboard?.writeText(formatted).then(() => {
      setCopied(true);
      setTimeout(() => setCopied(false), 1400);
    });
  };

  return (
    <div className={cn('group relative rounded-md border border-border bg-muted/40', className)}>
      <Button
        type="button"
        size="icon"
        variant="ghost"
        onClick={handleCopy}
        className="absolute right-1.5 top-1.5 h-6 w-6 opacity-70 transition-opacity hover:opacity-100"
        title="Copy to clipboard"
      >
        {copied ? <Check className="h-3.5 w-3.5 text-emerald-500" /> : <Copy className="h-3.5 w-3.5" />}
      </Button>
      <pre className={cn('overflow-auto p-3 pr-9 font-mono text-[11px] leading-relaxed text-foreground', maxHeight)}>
        {formatted}
      </pre>
    </div>
  );
}
