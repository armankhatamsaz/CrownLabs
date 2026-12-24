import { useContext, useEffect, useMemo } from 'react';
import { ErrorContext } from '../../../../errorHandling/ErrorContext';
import { ErrorTypes } from '../../../../errorHandling/utils';
import {
  useCrownJobsLabelSelectorQuery,
  type UpdatedCrownJobsLabelSelectorSubscription,
} from '../../../../generated-types';
import { updatedCrownJobsLabelSelector } from '../../../../graphql-components/subscription';
import type { Instance, Workspace } from '../../../../utils';
import { updateJobs, type CrownJob } from '../../TableInstance/Jobs/jobsUtils';

/** A job as the managers of its workspace see it. */
export type WorkspaceJob = CrownJob & {
  workspaceName: string;
  tenantId: string;
  /** empty if the user has no more instances in the managed workspaces */
  tenantName: string;
  /** empty if the instance of the job does not exist anymore */
  templateName: string;
};

/**
 * The jobs of the workspaces that have a job queue, whoever runs them, kept up
 * to date by the CrownJob subscription. The names of their users and templates
 * come from the instances.
 */
export const useWorkspaceJobs = (
  workspaces: Workspace[],
  instances: Instance[],
) => {
  const { apolloErrorCatcher, makeErrorCatcher } = useContext(ErrorContext);
  const names = workspaces.filter(ws => ws.jobQueue).map(ws => ws.name);
  const selector = `crownlabs.polito.it/workspace in (${names.join(',')})`;
  const skip = names.length === 0;
  const { data, loading, error, refetch, subscribeToMore } =
    useCrownJobsLabelSelectorQuery({
      variables: { labels: selector },
      skip,
      onError: apolloErrorCatcher,
      fetchPolicy: 'cache-and-network',
    });

  useEffect(() => {
    if (skip || loading || error) return;

    const unsubscribe =
      subscribeToMore<UpdatedCrownJobsLabelSelectorSubscription>({
        document: updatedCrownJobsLabelSelector,
        variables: { labels: selector },
        onError: makeErrorCatcher(ErrorTypes.GenericError),
        updateQuery: (previous, { subscriptionData }) => {
          const { crownJobList } = previous;
          const { crownJob, updateType } =
            subscriptionData.data?.updatedCrownJob ?? {};
          if (!crownJobList || !crownJob) return previous;
          const crownJobs = updateJobs(
            crownJobList.crownJobs,
            crownJob,
            updateType,
          );
          return { ...previous, crownJobList: { ...crownJobList, crownJobs } };
        },
      });

    return unsubscribe;
  }, [skip, loading, error, subscribeToMore, selector, makeErrorCatcher]);

  const crownJobs = data?.crownJobList?.crownJobs;

  const jobs = useMemo(() => {
    const byId = new Map(instances.map(item => [item.id, item]));
    const byNamespace = new Map(
      instances.map(item => [item.tenantNamespace, item]),
    );
    return (crownJobs ?? [])
      .filter(job => job !== null)
      .map((job): WorkspaceJob => {
        const labels = job.metadata?.labels as Record<string, string> | null;
        const namespace = job.metadata?.namespace ?? '';
        const tenant = byNamespace.get(namespace);
        const instance = byId.get(`${namespace}/${job.spec?.instance}`);
        return {
          ...job,
          workspaceName: labels?.crownlabsPolitoItWorkspace ?? '',
          tenantId: tenant?.tenantId ?? namespace.replace(/^tenant-/, ''),
          tenantName: tenant?.tenantDisplayName.replace('\n', ' ') ?? '',
          templateName: instance?.templatePrettyName ?? '',
        };
      });
  }, [crownJobs, instances]);

  return { jobs, refetchJobs: refetch };
};
