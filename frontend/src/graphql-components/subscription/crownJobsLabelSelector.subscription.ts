import gql from 'graphql-tag';

export default gql`
  subscription updatedCrownJobsLabelSelector($labels: String) {
    updatedCrownJob: itPolitoCrownlabsV1alpha2CrownJobLabelsUpdate(
      labelSelector: $labels
    ) {
      updateType
      crownJob: payload {
        metadata {
          name
          namespace
          labels
          creationTimestamp
          deletionTimestamp
        }
        spec {
          instance
          prettyName
          args
          maxRunTime
        }
        status {
          phase
          reason
          message
          queuePosition
          deadline
          runFolder
        }
      }
    }
  }
`;
