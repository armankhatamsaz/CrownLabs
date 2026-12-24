import { List, Space, Tooltip, Typography } from 'antd';
import type { FC } from 'react';
import { CrownJobStatusPhase } from '../../../../generated-types';
import DeleteJobButton from './DeleteJobButton';
import JobStatus from './JobStatus';
import type { CrownJob } from './jobsUtils';

const { Text } = Typography;

export interface IJobListProps {
  jobs: CrownJob[];
  emptyText: string;
  onDeleted: () => Promise<unknown>;
}

const formatTime = (timestamp?: string | null) =>
  timestamp ? new Date(timestamp).toLocaleString() : '-';

const JobList: FC<IJobListProps> = ({ ...props }) => {
  const { jobs, emptyText, onDeleted } = props;

  return (
    <div className="max-h-96 overflow-y-auto">
      <List
        dataSource={jobs}
        rowKey={job => job.metadata?.name ?? ''}
        locale={{ emptyText }}
        renderItem={job => {
          const name = job.metadata?.name ?? '';
          const { phase, reason, message, queuePosition, deadline, runFolder } =
            job.status ?? {};
          return (
            <List.Item className="px-0 flex-nowrap">
              <div className="w-10 shrink-0 self-start">
                <JobStatus phase={phase} queuePosition={queuePosition} />
              </div>
              <div className="w-full flex flex-col gap-1 pr-2">
                <div className="flex items-center justify-between gap-2">
                  <Space size="middle" wrap>
                    <Text strong>{job.spec?.prettyName || name}</Text>
                    <Tooltip title={reason}>
                      <Text type="secondary">{phase ?? 'Created'}</Text>
                    </Tooltip>
                  </Space>
                  <DeleteJobButton job={job} onDeleted={onDeleted} />
                </div>
                {message && <Text>{message}</Text>}
                {deadline && phase === CrownJobStatusPhase.Running && (
                  <Text type="secondary">
                    If it is still running at {formatTime(deadline)}, it will be
                    stopped.
                  </Text>
                )}
                {runFolder && (
                  <Text type="secondary">
                    Output folder: <Text code>{runFolder}</Text>, on the disk of
                    the instance
                  </Text>
                )}
                <Text type="secondary" className="text-xs">
                  {name} · created {formatTime(job.metadata?.creationTimestamp)}
                </Text>
              </div>
            </List.Item>
          );
        }}
      />
    </div>
  );
};

export default JobList;
