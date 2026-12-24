import { Button, Popconfirm } from 'antd';
import { useContext, useState, type FC } from 'react';
import { ErrorContext } from '../../../../errorHandling/ErrorContext';
import { withApiMessage } from '../../../../errorHandling/utils';
import { useDeleteCrownJobMutation } from '../../../../generated-types';
import { isJobFinished, type CrownJob } from './jobsUtils';

export interface IDeleteJobButtonProps {
  job: CrownJob;
  /** the user of the job, if it is somebody else's */
  userName?: string;
  onDeleted: () => Promise<unknown>;
}

// Cancel and Delete both delete the CrownJob: a running job is stopped.
const DeleteJobButton: FC<IDeleteJobButtonProps> = ({ ...props }) => {
  const { job, userName, onDeleted } = props;
  const { name, namespace, deletionTimestamp } = job.metadata ?? {};
  const { apolloErrorCatcher } = useContext(ErrorContext);
  const [deleteCrownJob] = useDeleteCrownJobMutation({
    onError: error => apolloErrorCatcher(withApiMessage(error)),
  });
  const [deleting, setDeleting] = useState(false);

  const finished = isJobFinished(job);
  const beingDeleted = Boolean(deletionTimestamp);
  const thisJob = userName ? `this job of ${userName}` : 'this job';

  const remove = async () => {
    if (!name || !namespace) return;
    setDeleting(true);
    const result = await deleteCrownJob({
      variables: { tenantNamespace: namespace, name },
    });
    if (!result.errors) await onDeleted().catch(() => null);
    setDeleting(false);
  };

  return (
    <Popconfirm
      title={finished ? `Delete ${thisJob}?` : `Cancel ${thisJob}?`}
      description={
        finished
          ? 'The files in its output folder stay on the disk of the instance.'
          : 'The job is stopped and deleted.'
      }
      okText={finished ? 'Delete' : 'Cancel the job'}
      cancelText="Keep it"
      disabled={beingDeleted}
      onConfirm={remove}
    >
      <Button
        danger
        size="small"
        shape="round"
        disabled={beingDeleted}
        loading={deleting}
      >
        {beingDeleted ? 'Deleting' : finished ? 'Delete' : 'Cancel'}
      </Button>
    </Popconfirm>
  );
};

export default DeleteJobButton;
