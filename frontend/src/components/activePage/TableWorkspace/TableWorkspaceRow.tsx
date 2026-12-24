import { ThunderboltOutlined } from '@ant-design/icons';
import { Badge, Button, Space, Typography } from 'antd';
import { useMemo, useState, type FC } from 'react';
import type { Template, Workspace } from '../../../utils';
import { isJobFinished } from '../TableInstance/Jobs/jobsUtils';
import WorkspaceJobsModal, { type WorkspaceJob } from './WorkspaceJobs';

const { Text } = Typography;
export interface ITableWorkspaceRowProps {
  title: string;
  templates: Template[];
  id: string;
  expandRow: (rowId: string) => void;
  jobQueue: Workspace['jobQueue'];
  jobs: WorkspaceJob[];
  refetchJobs: () => Promise<unknown>;
}

const TableWorkspaceRow: FC<ITableWorkspaceRowProps> = ({ ...props }) => {
  const { title, templates, id, expandRow, jobQueue, jobs, refetchJobs } =
    props;
  const [showJobs, setShowJobs] = useState(false);

  const { nTotal, nRunning } = useMemo(() => {
    const nTotal = templates.reduce((acc, t) => acc + t.instances.length, 0);
    const nRunning = templates.reduce(
      (acc, t) => acc + t.instances.filter(i => i.running).length,
      0,
    );
    return { nTotal, nRunning };
  }, [templates]);

  return (
    <>
      <div
        className="w-full flex justify-between pr-2 cursor-pointer"
        onClick={() => expandRow(id)}
      >
        <Space size="middle">
          <Badge
            count={`${nRunning}/${nTotal}`}
            className="mx-0"
            color="magenta"
          />
          <Text className="font-bold w-48 xs:w-56 sm:w-max" ellipsis>
            {title}
          </Text>
        </Space>
        {jobQueue && (
          <Badge
            count={jobs.filter(job => !isJobFinished(job)).length}
            size="small"
          >
            <Button
              shape="round"
              icon={<ThunderboltOutlined />}
              aria-label="Job queue"
              onClick={event => {
                event.stopPropagation();
                setShowJobs(true);
              }}
            >
              <span className="hidden sm:inline">Job queue</span>
            </Button>
          </Badge>
        )}
      </div>
      {jobQueue && (
        <WorkspaceJobsModal
          workspaceName={title}
          jobQueue={jobQueue}
          jobs={jobs}
          open={showJobs}
          onClose={() => setShowJobs(false)}
          refetchJobs={refetchJobs}
        />
      )}
    </>
  );
};

export default TableWorkspaceRow;
