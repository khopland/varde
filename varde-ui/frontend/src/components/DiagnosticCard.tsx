import { useState } from 'react';
import { Check, Copy, ExternalLink } from 'lucide-react';
import type { Diagnostic, DiagnosticFix } from '@/api/types';
import { cn } from '@/lib/utils';
import { Button } from '@/components/ui/button';

const DOCS_BASE = 'https://github.com/khopland/varde/blob/main/';

const SEVERITY_BADGE: Record<Diagnostic['severity'], string> = {
  ERROR: 'bg-red-500/15 text-red-600 dark:text-red-400 border-red-500/30',
  WARNING: 'bg-amber-500/15 text-amber-700 dark:text-amber-400 border-amber-500/30',
  INFO: 'bg-sky-500/15 text-sky-700 dark:text-sky-400 border-sky-500/30',
};

export function DiagnosticDetails({ diagnostic }: { diagnostic: Diagnostic }) {
  const hasComparisons = diagnostic.comparisons.length > 0;
  const firstCmp = hasComparisons ? diagnostic.comparisons[0] : null;
  const showRight = diagnostic.comparisons.some((c) => c.right != null);

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center gap-2">
        <span
          className={cn(
            'inline-flex items-center rounded border px-1.5 py-0.5 font-mono text-xs font-semibold',
            SEVERITY_BADGE[diagnostic.severity],
          )}
        >
          {diagnostic.code}
        </span>
        <span className="text-sm font-medium">{diagnostic.headline}</span>
        {diagnostic.location && (
          <span className="rounded bg-muted px-1.5 py-0.5 font-mono text-xs text-muted-foreground">
            {diagnostic.location.label}
            {diagnostic.location.detail ? ` (${diagnostic.location.detail})` : ''}
          </span>
        )}
      </div>

      {diagnostic.summary && <p className="text-sm text-muted-foreground wrap-anywhere">{diagnostic.summary}</p>}

      {hasComparisons && firstCmp && (
        <div className="overflow-x-auto rounded-md border">
          <table className="w-full text-left text-xs">
            <thead className="border-b bg-muted/50 text-muted-foreground">
              <tr>
                <th className="px-3 py-1.5 font-medium">Setting</th>
                <th className="px-3 py-1.5 font-medium">{firstCmp.leftLabel}</th>
                {showRight && <th className="px-3 py-1.5 font-medium">{firstCmp.rightLabel}</th>}
              </tr>
            </thead>
            <tbody className="divide-y font-mono">
              {diagnostic.comparisons.map((cmp, idx) => {
                const differs = cmp.left != null && cmp.right != null && cmp.left !== cmp.right;
                return (
                  <tr key={`${cmp.field}-${idx}`}>
                    <td className="px-3 py-1.5 font-medium text-foreground">{cmp.field}</td>
                    <td
                      className={cn(
                        'px-3 py-1.5 wrap-anywhere',
                        differs && 'bg-emerald-500/10 text-emerald-700 dark:text-emerald-400',
                      )}
                    >
                      {cmp.left ?? '—'}
                    </td>
                    {showRight && (
                      <td
                        className={cn(
                          'px-3 py-1.5 wrap-anywhere',
                          differs && 'bg-red-500/10 text-red-700 dark:text-red-400',
                        )}
                      >
                        {cmp.right ?? '—'}
                      </td>
                    )}
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}

      {diagnostic.notes.length > 0 && (
        <ul className="space-y-1 text-xs text-muted-foreground">
          {diagnostic.notes.map((note, idx) => (
            <li key={idx} className="wrap-anywhere">
              <span className="font-semibold text-foreground">note:</span> {note}
            </li>
          ))}
        </ul>
      )}

      {diagnostic.fixes.length > 0 && (
        <div className="space-y-2">
          {diagnostic.fixes.map((fix, idx) => (
            <FixBlock key={idx} fix={fix} />
          ))}
        </div>
      )}

      {diagnostic.docPath && (
        <div>
          <a
            href={`${DOCS_BASE}${diagnostic.docPath}`}
            target="_blank"
            rel="noreferrer"
            className="inline-flex items-center gap-1 text-xs text-muted-foreground underline-offset-4 hover:text-foreground hover:underline"
          >
            <ExternalLink className="h-3 w-3" />
            {diagnostic.docPath}
          </a>
        </div>
      )}
    </div>
  );
}

function FixBlock({ fix }: { fix: DiagnosticFix }) {
  const [copied, setCopied] = useState(false);

  const handleCopy = () => {
    if (!fix.snippet) return;
    void navigator.clipboard?.writeText(fix.snippet).then(() => {
      setCopied(true);
      setTimeout(() => setCopied(false), 1500);
    });
  };

  return (
    <div className="rounded-md bg-muted/60 p-3 text-sm">
      <div className="flex items-start justify-between gap-2">
        <p className="text-xs font-medium text-foreground wrap-anywhere">
          <span className="text-emerald-600 dark:text-emerald-400">help:</span> {fix.title}
        </p>
        {fix.snippet && (
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="h-6 px-2 text-xs"
            onClick={handleCopy}
            aria-label="Copy snippet"
          >
            {copied ? <Check className="h-3 w-3 text-emerald-500" /> : <Copy className="h-3 w-3" />}
            {copied ? 'Copied' : 'Copy'}
          </Button>
        )}
      </div>
      {fix.snippet && (
        <pre className="mt-2 overflow-x-auto rounded bg-background/80 p-2 font-mono text-xs leading-relaxed">
          <code>{fix.snippet}</code>
        </pre>
      )}
    </div>
  );
}
