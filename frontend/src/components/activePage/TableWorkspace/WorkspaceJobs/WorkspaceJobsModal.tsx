import { SearchOutlined } from '@ant-design/icons';
import {
  Alert,
  Button,
  Collapse,
  Input,
  Modal,
  Table,
  Typography,
  type TableColumnsType,
} from 'antd';
import { useState, type FC } from 'react';
import { CrownJobStatusPhase } from '../../../../generated-types';
import { multiStringIncludes, type Workspace } from '../../../../utils';
import DeleteJobButton from '../../TableInstance/Jobs/DeleteJobButton';
import JobStatus from '../../TableInstance/Jobs/JobStatus';
import {
  inQueueOrder,
  isJobFinished,
  newestFirst,
} from '../../TableInstance/Jobs/jobsUtils';
import type { WorkspaceJob } from './useWorkspaceJobs';

const { Text } = Typography;

export interface IWorkspaceJobsModalProps {
  workspaceName: string;
  jobQueue: NonNullable<Workspace['jobQueue']>;
  jobs: WorkspaceJob[];
  open: boolean;
  onClose: () => void;
  refetchJobs: () => Promise<unknown>;
}

const formatTime = (timestamp?: string | null) =>
  timestamp
    ? new Date(timestamp).toLocaleString([], {
        day: 'numeric',
        month: 'short',
        hour: '2-digit',
        minute: '2-digit',
      })
    : '-';

// The operator writes the messages to the user of the job ("Your job ...").
const forManagers = (message: string) =>
  message.replace(/\b(y)our job\b/gi, (_, y) =>
    y === 'Y' ? 'The job' : 'the job',
  );

const isWaiting = ({ status }: WorkspaceJob) =>
  !status?.phase || status.phase === CrownJobStatusPhase.Waiting;

// The job queue of a workspace, for its managers: the jobs of all its users.
// The active ones are listed in the order of the queue, the finished ones in a
// section that opens.
const WorkspaceJobsModal: FC<IWorkspaceJobsModalProps> = ({ ...props }) => {
  const { workspaceName, jobQueue, jobs, open, onClose, refetchJobs } = props;
  const [search, setSearch] = useState('');

  const active = jobs.filter(job => !isJobFinished(job));
  const waiting = active.filter(isWaiting).length;

  const found = (job: WorkspaceJob) =>
    multiStringIncludes(
      search,
      job.spec?.prettyName ?? '',
      job.metadata?.name ?? '',
      job.tenantId,
      job.tenantName,
      job.templateName,
    );
  const finished = newestFirst(jobs.filter(isJobFinished).filter(found));

  const close = () => {
    setSearch('');
    onClose();
  };

  const columns: TableColumnsType<WorkspaceJob> = [
    {
      key: 'status',
      width: 48,
      render: (_, { status }) => (
        <JobStatus
          phase={status?.phase}
          queuePosition={status?.queuePosition}
        />
      ),
    },
    {
      key: 'job',
      title: 'Job',
      render: (_, { metadata, spec, status }) => (
        <div className="flex flex-col">
          <Text strong>{spec?.prettyName || metadata?.name}</Text>
          {status?.message && (
            <Text type="secondary" className="text-xs">
              {forManagers(status.message)}
              {status.deadline &&
                status.phase === CrownJobStatusPhase.Running &&
                ` If it is still running at ${formatTime(status.deadline)}, it will be stopped.`}
            </Text>
          )}
        </div>
      ),
    },
    {
      key: 'user',
      title: 'User',
      width: 170,
      render: (_, { tenantName, tenantId }) => (
        <div className="flex flex-col">
          <Text>{tenantName || tenantId}</Text>
          {tenantName && (
            <Text type="secondary" className="text-xs">
              {tenantId}
            </Text>
          )}
        </div>
      ),
    },
    {
      key: 'template',
      title: 'Template',
      width: 150,
      render: (_, { templateName }) => templateName || '-',
    },
    {
      key: 'created',
      title: 'Created',
      width: 130,
      render: (_, { metadata }) => (
        <Text className="whitespace-nowrap">
          {formatTime(metadata?.creationTimestamp)}
        </Text>
      ),
    },
    {
      key: 'delete',
      width: 100,
      align: 'right',
      fixed: 'right',
      render: (_, job) => (
        <DeleteJobButton
          job={job}
          userName={job.tenantName || job.tenantId}
          onDeleted={refetchJobs}
        />
      ),
    },
  ];

  const jobsTable = (dataSource: WorkspaceJob[]) => (
    <Table
      size="small"
      rowKey={job => `${job.metadata?.namespace}/${job.metadata?.name}`}
      columns={columns}
      dataSource={dataSource}
      locale={{ emptyText: search ? 'No jobs found' : 'No active jobs' }}
      pagination={{ hideOnSinglePage: true, showSizeChanger: false }}
      scroll={{ x: 820 }}
    />
  );

  return (
    <Modal
      title={`Job queue: ${workspaceName}`}
      width={1000}
      open={open}
      onCancel={close}
      footer={<Button onClick={close}>Close</Button>}
      centered
      destroyOnHidden
    >
      {!jobQueue.ready && (
        <Alert
          className="mb-3"
          type="warning"
          showIcon
          message={`The job queue is not ready: ${jobQueue.message}`}
        />
      )}
      <div className="flex flex-wrap items-center justify-between gap-2 mb-3">
        <Input
          allowClear
          className="max-w-xs"
          prefix={<SearchOutlined />}
          placeholder="Search a user, a job or a template"
          value={search}
          onChange={event => setSearch(event.target.value)}
        />
        <Text type="secondary">
          {active.length - waiting} running, {waiting} waiting
        </Text>
      </div>
      {jobsTable(inQueueOrder(active.filter(found)))}
      {finished.length > 0 && (
        <Collapse
          ghost
          className="mt-2"
          items={[
            {
              key: 'finished',
              label: `Finished jobs (${finished.length})`,
              children: jobsTable(finished),
            },
          ]}
        />
      )}
    </Modal>
  );
};

export default WorkspaceJobsModal;
