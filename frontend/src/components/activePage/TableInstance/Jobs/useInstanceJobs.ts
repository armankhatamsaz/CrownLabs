import { useContext, useEffect, useMemo } from 'react';
import { ErrorContext } from '../../../../errorHandling/ErrorContext';
import { ErrorTypes } from '../../../../errorHandling/utils';
import {
  useCrownJobsQuery,
  type UpdatedCrownJobsSubscription,
} from '../../../../generated-types';
import { updatedCrownJobs } from '../../../../graphql-components/subscription';
import type { Instance } from '../../../../utils';
import {
  instanceJobs,
  isJobFinished,
  updateJobs,
  type CrownJob,
} from './jobsUtils';

const NO_JOBS: (CrownJob | null)[] = [];

/** The jobs of an instance, kept up to date by the CrownJob subscription. */
export const useInstanceJobs = (instance: Instance, skip: boolean) => {
  const { tenantNamespace } = instance;
  const { apolloErrorCatcher, makeErrorCatcher } = useContext(ErrorContext);
  const { data, loading, error, refetch, subscribeToMore } = useCrownJobsQuery({
    variables: { tenantNamespace },
    skip,
    onError: apolloErrorCatcher,
    // The jobs may have changed while no instance was shown.
    fetchPolicy: 'cache-and-network',
  });

  useEffect(() => {
    if (skip || loading || error) return;

    const unsubscribe = subscribeToMore<UpdatedCrownJobsSubscription>({
      document: updatedCrownJobs,
      variables: { tenantNamespace },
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
  }, [
    skip,
    loading,
    error,
    subscribeToMore,
    tenantNamespace,
    makeErrorCatcher,
  ]);

  const namespaceJobs = data?.crownJobList?.crownJobs ?? NO_JOBS;

  return useMemo(() => {
    const jobs = instanceJobs(namespaceJobs, instance.name);
    return {
      jobs,
      activeCount: jobs.filter(job => !isJobFinished(job)).length,
      refetch,
    };
  }, [namespaceJobs, instance.name, refetch]);
};
