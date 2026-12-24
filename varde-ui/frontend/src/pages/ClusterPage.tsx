import { useQuery } from '@tanstack/react-query';
import { Database, Server } from 'lucide-react';
import { api } from '@/api/client';
import { useAppContext } from '@/lib/app-context';
import { formatBytes, formatRelativeTime, formatTimestamp } from '@/lib/utils';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { StatusBadge } from '@/components/varde/StatusBadge';

export function ClusterPage() {
  const { refreshMs } = useAppContext();

  const { data: nodes = [], isLoading: nodesLoading } = useQuery({
    queryKey: ['nodes'],
    queryFn: api.nodes,
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const { data: indexStats = [], isLoading: indexLoading } = useQuery({
    queryKey: ['index-stats'],
    queryFn: api.indexStats,
    refetchInterval: refreshMs > 0 ? Math.max(refreshMs * 4, 15000) : false,
  });

  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-lg font-semibold tracking-tight">Cluster &amp; Postgres health</h1>
        <p className="text-xs text-muted-foreground">
          Worker heartbeats, concurrency saturation, and Postgres index footprint.
        </p>
      </div>

      <Card>
        <CardHeader className="flex-row items-center gap-2 space-y-0">
          <Server className="h-4 w-4 text-primary" />
          <div>
            <CardTitle>Worker nodes ({nodes.length})</CardTitle>
            <CardDescription>
              Nodes that run tasks, and which topics each runs. Producer-only nodes only push, so they are not listed.
            </CardDescription>
          </div>
        </CardHeader>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Node ID</TableHead>
                <TableHead>Status</TableHead>
                <TableHead>Topics</TableHead>
                <TableHead>Last heartbeat</TableHead>
                <TableHead>Started</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {nodesLoading ? (
                <TableRow>
                  <TableCell colSpan={5} className="py-8 text-center text-muted-foreground">
                    Loading nodes...
                  </TableCell>
                </TableRow>
              ) : nodes.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={5} className="py-8 text-center text-muted-foreground">
                    No worker nodes registered yet.
                  </TableCell>
                </TableRow>
              ) : (
                nodes.map((n) => {
                  return (
                    <TableRow key={n.nodeId}>
                      <TableCell className="font-mono font-medium">{n.nodeId}</TableCell>
                      <TableCell>
                        <StatusBadge state={n.live ? 'LIVE' : 'STALE'} />
                      </TableCell>
                      <TableCell className="text-[11px]">
                        {n.topics.length === 0 ? (
                          <span className="text-muted-foreground">none</span>
                        ) : (
                          <span className="font-mono">{n.topics.join(', ')}</span>
                        )}
                      </TableCell>
                      <TableCell className="font-mono text-[11px]" title={formatTimestamp(n.lastSeenAt)}>
                        {formatRelativeTime(n.lastSeenAt)}
                      </TableCell>
                      <TableCell
                        className="font-mono text-[11px] text-muted-foreground"
                        title={formatTimestamp(n.startedAt)}
                      >
                        {formatRelativeTime(n.startedAt)}
                      </TableCell>
                    </TableRow>
                  );
                })
              )}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="flex-row items-center gap-2 space-y-0">
          <Database className="h-4 w-4 text-primary" />
          <div>
            <CardTitle>Postgres indexes ({indexStats.length})</CardTitle>
            <CardDescription>Indexes of the run queue, and how much of each is estimated to be empty space</CardDescription>
          </div>
        </CardHeader>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Index</TableHead>
                <TableHead>Validity</TableHead>
                <TableHead className="text-right">Size</TableHead>
                <TableHead className="text-right">Estimated bloat</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {indexLoading ? (
                <TableRow>
                  <TableCell colSpan={4} className="py-8 text-center text-muted-foreground">
                    Loading index stats...
                  </TableCell>
                </TableRow>
              ) : indexStats.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={4} className="py-8 text-center text-muted-foreground">
                    No index stats reported.
                  </TableCell>
                </TableRow>
              ) : (
                indexStats.map((idx) => (
                  <TableRow key={idx.indexName}>
                    <TableCell className="font-mono font-medium">{idx.indexName}</TableCell>
                    <TableCell>
                      <StatusBadge state={idx.valid ? 'OK' : 'INVALID'} />
                    </TableCell>
                    <TableCell className="text-right font-mono tabular-nums">{formatBytes(idx.indexBytes)}</TableCell>
                    <TableCell className="text-right font-mono tabular-nums">
                      {(idx.estimatedBloat * 100).toFixed(1)}%
                    </TableCell>
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
        </CardContent>
      </Card>
    </div>
  );
}
