/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.yarn.server.resourcemanager.scheduler.CARL;

import java.io.File;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.classification.InterfaceAudience.LimitedPrivate;
import org.apache.hadoop.classification.InterfaceStability.Evolving;
import org.apache.hadoop.conf.Configurable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authorize.AccessControlList;
import org.apache.hadoop.yarn.api.records.ApplicationAttemptId;
import org.apache.hadoop.yarn.api.records.ApplicationId;
import org.apache.hadoop.yarn.api.records.Container;
import org.apache.hadoop.yarn.api.records.ContainerId;
import org.apache.hadoop.yarn.api.records.ContainerStatus;
import org.apache.hadoop.yarn.api.records.NodeId;
import org.apache.hadoop.yarn.api.records.Priority;
import org.apache.hadoop.yarn.api.records.QueueACL;
import org.apache.hadoop.yarn.api.records.QueueInfo;
import org.apache.hadoop.yarn.api.records.QueueState;
import org.apache.hadoop.yarn.api.records.QueueUserACLInfo;
import org.apache.hadoop.yarn.api.records.Resource;
import org.apache.hadoop.yarn.api.records.ResourceRequest;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.exceptions.YarnRuntimeException;
import org.apache.hadoop.yarn.factories.RecordFactory;
import org.apache.hadoop.yarn.factory.providers.RecordFactoryProvider;
import org.apache.hadoop.yarn.server.resourcemanager.RMContext;
import org.apache.hadoop.yarn.server.resourcemanager.recovery.RMStateStore.RMState;
import org.apache.hadoop.yarn.server.resourcemanager.rmapp.RMAppEvent;
import org.apache.hadoop.yarn.server.resourcemanager.rmapp.RMAppEventType;
import org.apache.hadoop.yarn.server.resourcemanager.rmapp.RMAppState;
import org.apache.hadoop.yarn.server.resourcemanager.rmapp.attempt.RMAppAttemptEvent;
import org.apache.hadoop.yarn.server.resourcemanager.rmapp.attempt.RMAppAttemptEventType;
import org.apache.hadoop.yarn.server.resourcemanager.rmapp.attempt.RMAppAttemptState;
import org.apache.hadoop.yarn.server.resourcemanager.rmcontainer.RMContainer;
import org.apache.hadoop.yarn.server.resourcemanager.rmcontainer.RMContainerEventType;
import org.apache.hadoop.yarn.server.resourcemanager.rmcontainer.RMContainerImpl;
import org.apache.hadoop.yarn.server.resourcemanager.rmcontainer.RMContainerState;
import org.apache.hadoop.yarn.server.resourcemanager.rmnode.RMNode;
import org.apache.hadoop.yarn.server.resourcemanager.rmnode.UpdatedContainerInfo;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.AbstractYarnScheduler;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.ActiveUsersManager;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.Allocation;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.NodeType;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.Queue;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.QueueMetrics;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.SchedulerAppUtils;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.SchedulerApplication;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.SchedulerApplicationAttempt;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.SchedulerApplicationAttempt.ContainersAndNMTokensAllocation;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.SchedulerUtils;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.common.fica.FiCaSchedulerApp;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.common.fica.FiCaSchedulerNode;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.AppAddedSchedulerEvent;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.AppAttemptAddedSchedulerEvent;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.AppAttemptRemovedSchedulerEvent;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.AppRemovedSchedulerEvent;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.ContainerExpiredSchedulerEvent;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.ContainerRescheduledEvent;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.NodeAddedSchedulerEvent;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.NodeRemovedSchedulerEvent;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.NodeResourceUpdateSchedulerEvent;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.NodeUpdateSchedulerEvent;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.event.SchedulerEvent;
import org.apache.hadoop.yarn.server.utils.BuilderUtils;
import org.apache.hadoop.yarn.server.utils.Lock;
import org.apache.hadoop.yarn.util.resource.DefaultResourceCalculator;
import org.apache.hadoop.yarn.util.resource.ResourceCalculator;
import org.apache.hadoop.yarn.util.resource.Resources;

import com.google.common.annotations.VisibleForTesting;

import org.apache.hadoop.yarn.server.resourcemanager.scheduler.capacity.PrintInJSON;
import org.apache.hadoop.yarn.server.resourcemanager.scheduler.capacity.ApplicationInformation;
import org.apache.htrace.fasterxml.jackson.databind.ObjectMapper;

@LimitedPrivate("yarn")
@Evolving
@SuppressWarnings("unchecked")
public class CARLScheduler extends
        AbstractYarnScheduler<FiCaSchedulerApp, FiCaSchedulerNode> implements
        Configurable {

    private static final Log LOG = LogFactory.getLog(CARLScheduler.class);

    private static final RecordFactory recordFactory =
            RecordFactoryProvider.getRecordFactory(null);

    Configuration conf;

    private boolean usePortForNodeName;

    private ActiveUsersManager activeUsersManager;

    private static final String DEFAULT_QUEUE_NAME = "default";
    private QueueMetrics metrics;

    private final ResourceCalculator resourceCalculator = new DefaultResourceCalculator();

    //added by nana
    private Map<ApplicationId, ApplicationInformation> applicationLocalInfo = new ConcurrentSkipListMap<>();
    private Map<ApplicationId, PrintInJSON> printInJSONMap = new HashMap<>();

    private Map<String, NodeId> nameToNode = new ConcurrentHashMap();

    private final Queue DEFAULT_QUEUE = new Queue() {
        @Override
        public String getQueueName() {
            return DEFAULT_QUEUE_NAME;
        }

        @Override
        public QueueMetrics getMetrics() {
            return metrics;
        }

        @Override
        public QueueInfo getQueueInfo(
                boolean includeChildQueues, boolean recursive) {
            QueueInfo queueInfo = recordFactory.newRecordInstance(QueueInfo.class);
            queueInfo.setQueueName(DEFAULT_QUEUE.getQueueName());
            queueInfo.setCapacity(1.0f);
            if (clusterResource.getMemory() == 0) {
                queueInfo.setCurrentCapacity(0.0f);
            } else {
                queueInfo.setCurrentCapacity((float) usedResource.getMemory()
                        / clusterResource.getMemory());
            }
            queueInfo.setMaximumCapacity(1.0f);
            queueInfo.setChildQueues(new ArrayList<QueueInfo>());
            queueInfo.setQueueState(QueueState.RUNNING);
            return queueInfo;
        }

        public Map<QueueACL, AccessControlList> getQueueAcls() {
            Map<QueueACL, AccessControlList> acls =
                    new HashMap<QueueACL, AccessControlList>();
            for (QueueACL acl : QueueACL.values()) {
                acls.put(acl, new AccessControlList("*"));
            }
            return acls;
        }

        @Override
        public List<QueueUserACLInfo> getQueueUserAclInfo(
                UserGroupInformation unused) {
            QueueUserACLInfo queueUserAclInfo =
                    recordFactory.newRecordInstance(QueueUserACLInfo.class);
            queueUserAclInfo.setQueueName(DEFAULT_QUEUE_NAME);
            queueUserAclInfo.setUserAcls(Arrays.asList(QueueACL.values()));
            return Collections.singletonList(queueUserAclInfo);
        }

        @Override
        public boolean hasAccess(QueueACL acl, UserGroupInformation user) {
            return getQueueAcls().get(acl).isUserAllowed(user);
        }

        @Override
        public ActiveUsersManager getActiveUsersManager() {
            return activeUsersManager;
        }

        @Override
        public void recoverContainer(Resource clusterResource,
                                     SchedulerApplicationAttempt schedulerAttempt, RMContainer rmContainer) {
            if (rmContainer.getState().equals(RMContainerState.COMPLETED)) {
                return;
            }
            increaseUsedResources(rmContainer);
            updateAppHeadRoom(schedulerAttempt);
            updateAvailableResourcesMetrics();
        }

        @Override
        public Set<String> getAccessibleNodeLabels() {
            // TODO add implementation for FIFO scheduler
            return null;
        }

        @Override
        public String getDefaultNodeLabelExpression() {
            // TODO add implementation for FIFO scheduler
            return null;
        }
    };

    public CARLScheduler() {
        super(CARLScheduler.class.getName());
    }

    private synchronized void initScheduler(Configuration conf) {
        validateConf(conf);
        //Use ConcurrentSkipListMap because applications need to be ordered
        this.applications =
                new ConcurrentSkipListMap<ApplicationId, SchedulerApplication<FiCaSchedulerApp>>();
        this.minimumAllocation =
                Resources.createResource(conf.getInt(
                        YarnConfiguration.RM_SCHEDULER_MINIMUM_ALLOCATION_MB,
                        YarnConfiguration.DEFAULT_RM_SCHEDULER_MINIMUM_ALLOCATION_MB));
        initMaximumResourceCapability(
                Resources.createResource(conf.getInt(
                                YarnConfiguration.RM_SCHEDULER_MAXIMUM_ALLOCATION_MB,
                                YarnConfiguration.DEFAULT_RM_SCHEDULER_MAXIMUM_ALLOCATION_MB),
                        conf.getInt(
                                YarnConfiguration.RM_SCHEDULER_MAXIMUM_ALLOCATION_VCORES,
                                YarnConfiguration.DEFAULT_RM_SCHEDULER_MAXIMUM_ALLOCATION_VCORES)));
        this.usePortForNodeName = conf.getBoolean(
                YarnConfiguration.RM_SCHEDULER_INCLUDE_PORT_IN_NODE_NAME,
                YarnConfiguration.DEFAULT_RM_SCHEDULER_USE_PORT_FOR_NODE_NAME);
        this.metrics = QueueMetrics.forQueue(DEFAULT_QUEUE_NAME, null, false,
                conf);
        this.activeUsersManager = new ActiveUsersManager(metrics);
    }

    @Override
    public void serviceInit(Configuration conf) throws Exception {
        initScheduler(conf);
        super.serviceInit(conf);
    }

    @Override
    public void serviceStart() throws Exception {
        super.serviceStart();
    }

    @Override
    public void serviceStop() throws Exception {
        super.serviceStop();
    }

    @Override
    public synchronized void setConf(Configuration conf) {
        this.conf = conf;
    }

    private void validateConf(Configuration conf) {
        // validate scheduler memory allocation setting
        int minMem = conf.getInt(
                YarnConfiguration.RM_SCHEDULER_MINIMUM_ALLOCATION_MB,
                YarnConfiguration.DEFAULT_RM_SCHEDULER_MINIMUM_ALLOCATION_MB);
        int maxMem = conf.getInt(
                YarnConfiguration.RM_SCHEDULER_MAXIMUM_ALLOCATION_MB,
                YarnConfiguration.DEFAULT_RM_SCHEDULER_MAXIMUM_ALLOCATION_MB);

        if (minMem <= 0 || minMem > maxMem) {
            throw new YarnRuntimeException("Invalid resource scheduler memory"
                    + " allocation configuration"
                    + ", " + YarnConfiguration.RM_SCHEDULER_MINIMUM_ALLOCATION_MB
                    + "=" + minMem
                    + ", " + YarnConfiguration.RM_SCHEDULER_MAXIMUM_ALLOCATION_MB
                    + "=" + maxMem + ", min and max should be greater than 0"
                    + ", max should be no smaller than min.");
        }
    }

    @Override
    public synchronized Configuration getConf() {
        return conf;
    }

    @Override
    public int getNumClusterNodes() {
        return nodes.size();
    }

    @Override
    public synchronized void setRMContext(RMContext rmContext) {
        this.rmContext = rmContext;
    }

    @Override
    public synchronized void
    reinitialize(Configuration conf, RMContext rmContext) throws IOException
    {
        setConf(conf);
    }

    @Override
    public Allocation allocate(
            ApplicationAttemptId applicationAttemptId, List<ResourceRequest> ask,
            List<ContainerId> release, List<String> blacklistAdditions, List<String> blacklistRemovals) {
        FiCaSchedulerApp application = getApplicationAttempt(applicationAttemptId);
        if (application == null) {
            LOG.error("Calling allocate on removed or non existent application " +
                    applicationAttemptId.getApplicationId());
            return EMPTY_ALLOCATION;
        }

        // The allocate may be the leftover from previous attempt, and it will
        // impact current attempt, such as confuse the request and allocation for
        // current attempt's AM container.
        // Note outside precondition check for the attempt id may be
        // outdated here, so double check it here is necessary.
        if (!application.getApplicationAttemptId().equals(applicationAttemptId)) {
            LOG.error("Calling allocate on previous or removed " +
                    "or non existent application attempt " + applicationAttemptId);
            return EMPTY_ALLOCATION;
        }

        // Sanity check
        SchedulerUtils.normalizeRequests(ask, resourceCalculator,
                clusterResource, minimumAllocation, getMaximumResourceCapability());

        // Release containers
        releaseContainers(release, application);

        synchronized (application) {

            // make sure we aren't stopping/removing the application
            // when the allocate comes in
            if (application.isStopped()) {
                LOG.info("Calling allocate on a stopped " +
                        "application " + applicationAttemptId);
                return EMPTY_ALLOCATION;
            }

            if (!ask.isEmpty()) {
                LOG.debug("allocate: pre-update" +
                        " applicationId=" + applicationAttemptId +
                        " application=" + application);
                application.showRequests();

                // Update application requests
                application.updateResourceRequests(ask);

                LOG.debug("allocate: post-update" +
                        " applicationId=" + applicationAttemptId +
                        " application=" + application);
                application.showRequests();

                LOG.debug("allocate:" +
                        " applicationId=" + applicationAttemptId +
                        " #ask=" + ask.size());
            }

            application.updateBlacklist(blacklistAdditions, blacklistRemovals);
            ContainersAndNMTokensAllocation allocation =
                    application.pullNewlyAllocatedContainersAndNMTokens();
            Resource headroom = application.getHeadroom();
            application.setApplicationHeadroomForMetrics(headroom);
            return new Allocation(allocation.getContainerList(), headroom, null,
                    null, null, allocation.getNMTokenList());
        }
    }

    private FiCaSchedulerNode getNode(NodeId nodeId) {
        return nodes.get(nodeId);
    }

    @VisibleForTesting
    public synchronized void addApplication(ApplicationId applicationId,
                                            String queue, String user, boolean isAppRecovering) {
        SchedulerApplication<FiCaSchedulerApp> application =
                new SchedulerApplication<FiCaSchedulerApp>(DEFAULT_QUEUE, user);
        applications.put(applicationId, application);
        //added by nana
        applicationLocalInfo.put(
                applicationId,
                new ApplicationInformation(applicationId,  rmContext));  // added by nana
        PrintInJSON printInJSON = new PrintInJSON();
        printInJSON.applicationId = applicationId.toString();
        printInJSON.deadline = applicationId.getApplicationDeadline();
        printInJSON.split = applicationLocalInfo.get(applicationId).getSplitLocal();
        printInJSON.startTime = rmContext.getRMApps().get(applicationId).getStartTime();
        printInJSON.submitTime = rmContext.getRMApps().get(applicationId).getSubmitTime();
        printInJSONMap.put(applicationId,printInJSON);

        metrics.submitApp(user);
        LOG.info("Accepted application " + applicationId + " from user: " + user
                + ", currently num of applications: " + applications.size());
        if (isAppRecovering) {
            if (LOG.isDebugEnabled()) {
                LOG.debug(applicationId + " is recovering. Skip notifying APP_ACCEPTED");
            }
        } else {
            rmContext.getDispatcher().getEventHandler()
                    .handle(new RMAppEvent(applicationId, RMAppEventType.APP_ACCEPTED));
        }
    }

    @VisibleForTesting
    public synchronized void
    addApplicationAttempt(ApplicationAttemptId appAttemptId,
                          boolean transferStateFromPreviousAttempt,
                          boolean isAttemptRecovering) {
        SchedulerApplication<FiCaSchedulerApp> application =
                applications.get(appAttemptId.getApplicationId());
        String user = application.getUser();
        // TODO: Fix store
        FiCaSchedulerApp schedulerApp =
                new FiCaSchedulerApp(appAttemptId, user, DEFAULT_QUEUE,
                        activeUsersManager, this.rmContext);

        if (transferStateFromPreviousAttempt) {
            schedulerApp.transferStateFromPreviousAttempt(application
                    .getCurrentAppAttempt());
        }
        application.setCurrentAppAttempt(schedulerApp);

        metrics.submitAppAttempt(user);
        LOG.info("Added Application Attempt " + appAttemptId
                + " to scheduler from user " + application.getUser());
        if (isAttemptRecovering) {
            if (LOG.isDebugEnabled()) {
                LOG.debug(appAttemptId
                        + " is recovering. Skipping notifying ATTEMPT_ADDED");
            }
        } else {
            rmContext.getDispatcher().getEventHandler().handle(
                    new RMAppAttemptEvent(appAttemptId,
                            RMAppAttemptEventType.ATTEMPT_ADDED));
        }
    }

    private synchronized void doneApplication(ApplicationId applicationId,
                                              RMAppState finalState) {
        SchedulerApplication<FiCaSchedulerApp> application =
                applications.get(applicationId);
        if (application == null){
            LOG.warn("Couldn't find application " + applicationId);
            return;
        }

        // Inform the activeUsersManager
        activeUsersManager.deactivateApplication(application.getUser(),
                applicationId);
        application.stop(finalState);
        applications.remove(applicationId);

        // added by nana
        applicationLocalInfo.remove(applicationId);
        printInJSONMap.get(applicationId).finishTime = rmContext.getRMApps().get(applicationId).getFinishTime();
        int[][] localityStatistics = rmContext.getRMApps().get(applicationId).getCurrentAppAttempt().
                getRMAppAttemptMetrics().getLocalityStatistics(); // added by nana
        printInJSONMap.get(applicationId).setLocalityStatistics(localityStatistics); // added by nana
        printInJSONMap.get(applicationId).finalAppStatus = rmContext.getRMApps().get(
                applicationId).getCurrentAppAttempt().getFinalApplicationStatus().toString(); // added by nana
        ObjectMapper objectMapper = new ObjectMapper();
        try {
            // 将 PrintInJSON对象的属性保存到 JSON 文件中
            objectMapper.writeValue(
                    new File("/home/hadoop/yarn-common/experiments_output/jsonFiles/T2FA/"+
                            printInJSONMap.get(applicationId).applicationId+".json"),
                    printInJSONMap.get(applicationId));
        } catch (IOException e) {
            e.printStackTrace();
        }
        //printInJSONMap.remove(application.getApplicationId());

    }

    private synchronized void doneApplicationAttempt(
            ApplicationAttemptId applicationAttemptId,
            RMAppAttemptState rmAppAttemptFinalState, boolean keepContainers)
            throws IOException {
        FiCaSchedulerApp attempt = getApplicationAttempt(applicationAttemptId);
        SchedulerApplication<FiCaSchedulerApp> application =
                applications.get(applicationAttemptId.getApplicationId());
        if (application == null || attempt == null) {
            throw new IOException("Unknown application " + applicationAttemptId +
                    " has completed!");
        }

        // Kill all 'live' containers
        for (RMContainer container : attempt.getLiveContainers()) {
            if (keepContainers
                    && container.getState().equals(RMContainerState.RUNNING)) {
                // do not kill the running container in the case of work-preserving AM
                // restart.
                LOG.info("Skip killing " + container.getContainerId());
                continue;
            }
            completedContainer(container,
                    SchedulerUtils.createAbnormalContainerStatus(
                            container.getContainerId(), SchedulerUtils.COMPLETED_APPLICATION),
                    RMContainerEventType.KILL);
        }

        // Clean up pending requests, metrics etc.
        attempt.stop(rmAppAttemptFinalState);
    }


    // Job class
    static class Job {
        int id;
        double utility;
        long deadline;
        long submissionTime;
        double size;
        double expectedRuntime;

        public Job(int id, double utility, long deadline, long submissionTime, double size, double expectedRuntime) {
            this.id = id;
            this.utility = utility;
            this.deadline = deadline;
            this.submissionTime = submissionTime;
            this.size = size;
            this.expectedRuntime = expectedRuntime;
        }
    }

    // ClusterState class
    static class ClusterState {
        double rMem, rGPU, rCPU;
        int runningJobs;
        int pendingJobs;

        public ClusterState(double rMem, double rGPU, double rCPU, int runningJobs, int pendingJobs) {
            this.rMem = rMem;
            this.rGPU = rGPU;
            this.rCPU = rCPU;
            this.runningJobs = runningJobs;
            this.pendingJobs = pendingJobs;
        }
    }

    // FullState class (cluster + job features)
    static class FullState {
        double rMem, rGPU, rCPU;
        int runningJobs, pendingJobs;
        double jobSize, jobRuntime, waitingTime;

        public FullState(ClusterState cluster, Job job, long currentTime) {
            this.rMem = cluster.rMem;
            this.rGPU = cluster.rGPU;
            this.rCPU = cluster.rCPU;
            this.runningJobs = cluster.runningJobs;
            this.pendingJobs = cluster.pendingJobs;
            this.jobSize = job.size;
            this.jobRuntime = job.expectedRuntime;
            this.waitingTime = currentTime - job.submissionTime;
        }

        public Map<String, Double> getFeatures() {
            Map<String, Double> features = new HashMap<>();
            features.put("rMem", rMem);
            features.put("rGPU", rGPU);
            features.put("rCPU", rCPU);
            features.put("runningJobs", (double) runningJobs);
            features.put("pendingJobs", (double) pendingJobs);
            features.put("jobSize", jobSize);
            features.put("jobRuntime", jobRuntime);
            features.put("waitingTime", waitingTime);
            return features;
        }

        public String getBinnedKey() {
            StringBuilder sb = new StringBuilder();
            sb.append("rMem:").append(bin(rMem, 0, 1, 10)).append("|");
            sb.append("rGPU:").append(bin(rGPU, 0, 1, 10)).append("|");
            sb.append("rCPU:").append(bin(rCPU, 0, 1, 10)).append("|");
            sb.append("running:").append(bin(runningJobs, 0, 100, 10)).append("|");
            sb.append("pending:").append(bin(pendingJobs, 0, 100, 10)).append("|");
            sb.append("jobSize:").append(bin(jobSize, 0, 1000, 10)).append("|");
            sb.append("jobRuntime:").append(bin(jobRuntime, 0, 3600, 10)).append("|");
            sb.append("waiting:").append(bin(waitingTime, 0, 3600, 10));
            return sb.toString();
        }

        private int bin(double value, double min, double max, int numBins) {
            if (value < min) return 0;
            if (value >= max) return numBins - 1;
            return (int) ((value - min) / ((max - min) / numBins));
        }
    }

    // NaiveBayesEstimator class
    static class NaiveBayesEstimator {
        private Map<String, List<Double>> successValues = new HashMap<>();
        private Map<String, List<Double>> failureValues = new HashMap<>();
        private int numSuccess = 0;
        private int numFailure = 0;
        private String[] featureNames = {"rMem", "rGPU", "rCPU", "runningJobs", "pendingJobs", "jobSize", "jobRuntime", "waitingTime"};

        public NaiveBayesEstimator() {
            for (String fn : featureNames) {
                successValues.put(fn, new ArrayList<>());
                failureValues.put(fn, new ArrayList<>());
            }
        }

        public void addData(FullState state, boolean success) {
            Map<String, Double> features = state.getFeatures();
            if (success) {
                numSuccess++;
                for (String fn : featureNames) {
                    successValues.get(fn).add(features.get(fn));
                }
            } else {
                numFailure++;
                for (String fn : featureNames) {
                    failureValues.get(fn).add(features.get(fn));
                }
            }
        }

        private double mean(List<Double> values) {
            if (values.isEmpty()) return 0.0;
            double sum = 0;
            for (double v : values) sum += v;
            return sum / values.size();
        }

        private double variance(List<Double> values) {
            if (values.size() < 2) return 0.0001; // Avoid zero variance
            double m = mean(values);
            double sum = 0;
            for (double v : values) sum += (v - m) * (v - m);
            return sum / (values.size() - 1);
        }

        private double gaussianPdf(double x, double mean, double var) {
            if (var == 0) return (x == mean) ? 1.0 : 0.0;
            return (1.0 / Math.sqrt(2 * Math.PI * var)) * Math.exp(- (x - mean) * (x - mean) / (2 * var));
        }

        public double computeProbability(FullState state) {
            Map<String, Double> features = state.getFeatures();
            double total = numSuccess + numFailure;
            if (total == 0) return 0.5; // Initial guess
            double pSuccess = (double) numSuccess / total;
            double pFailure = 1 - pSuccess;
            double pStateGivenSuccess = 1.0;
            double pStateGivenFailure = 1.0;
            for (String fn : featureNames) {
                double x = features.get(fn);
                double meanS = mean(successValues.get(fn));
                double varS = variance(successValues.get(fn));
                pStateGivenSuccess *= gaussianPdf(x, meanS, varS);
                double meanF = mean(failureValues.get(fn));
                double varF = variance(failureValues.get(fn));
                pStateGivenFailure *= gaussianPdf(x, meanF, varF);
            }
            double pState = pStateGivenSuccess * pSuccess + pStateGivenFailure * pFailure;
            if (pState == 0) return 0.5;
            return (pStateGivenSuccess * pSuccess) / pState;
        }
    }

    // CARL class
    static class CARL {
        private Map<String, Double> qTable = new HashMap<>();
        private NaiveBayesEstimator probEstimator = new NaiveBayesEstimator();
        private double alpha, gamma, ACoe;

        public CARL(double alpha, double gamma, double ACoe) {
            this.alpha = alpha;
            this.gamma = gamma;
            this.ACoe = ACoe;
        }

        public Job selectJob(List<Job> pendQ, ClusterState cluster, long currentTime) {
            Job selected = null;
            double maxQ = Double.NEGATIVE_INFINITY;
            for (Job job : pendQ) {
                FullState state = new FullState(cluster, job, currentTime);
                String key = state.getBinnedKey();
                double q = qTable.getOrDefault(key, 0.0);
                if (q > maxQ) {
                    maxQ = q;
                    selected = job;
                }
            }
            return selected;
        }

        public double computeReward(Job job, FullState state, long currentTime) {
            double p = probEstimator.computeProbability(state);
            double expectU = job.utility * p;
            if (currentTime > job.deadline) {
                return expectU + (currentTime - job.deadline) * ACoe;
            } else {
                return expectU;
            }
        }

        public void update(FullState oldState, double reward, boolean actualSuccess, ClusterState newCluster, long newCurrentTime, List<Job> newPendQ) {
            probEstimator.addData(oldState, actualSuccess);
            double maxNextQ = Double.NEGATIVE_INFINITY;
            for (Job job : newPendQ) {
                FullState nextFull = new FullState(newCluster, job, newCurrentTime);
                String nextKey = nextFull.getBinnedKey();
                double nextQ = qTable.getOrDefault(nextKey, 0.0);
                maxNextQ = Math.max(maxNextQ, nextQ);
            }
            if (newPendQ.isEmpty()) maxNextQ = 0;
            String oldKey = oldState.getBinnedKey();
            double oldQ = qTable.getOrDefault(oldKey, 0.0);
            double newQ = oldQ + alpha * (reward + gamma * maxNextQ - oldQ);
            qTable.put(oldKey, newQ);
        }
    }

    private ApplicationId chooseAppInCARLOrder(Set<ApplicationId> appIds) {

        // Parameters
        double alpha = 0.08;
        double gamma = 0.93;
        double ACoe = 0.2;

        CARL carl = new CARL(alpha, gamma, ACoe);

        List<Job> pendQ = new ArrayList<>();
        Map<Integer, ApplicationId> jobMapApp = new HashMap<>();
        int i = 0;
        for (Map.Entry<ApplicationId, SchedulerApplication<FiCaSchedulerApp>> e : applications
                .entrySet()){
            i = i + 1;
            pendQ.add(new Job(i, e.getUtility(), e.getDeadline(), e.getSubmissionTime(), e.getSize(), e.getExpectedRuntime()));
            jobMapApp.put(i, e.getApplicationId());
        }
        long currentTime = recordFactory.getCurrentTime();
        ClusterState cluster = new ClusterState(usedResource.getMemory(), usedResource.getGpu(), usedResource.getCpu(), applications.runningAppssize(), applications.size());

        while (!pendQ.isEmpty()) {
            // Select job
            Job selected = carl.selectJob(pendQ, cluster, currentTime);
            if (selected == null) break;

            FullState oldState = new FullState(cluster, selected, currentTime);
            double reward = carl.computeReward(selected, oldState, currentTime);

            double actualRuntime = selected.expectedRuntime * (1 + Math.random() * 0.5 - 0.25);
            long finishTime = currentTime + (long) actualRuntime;
            boolean actualSuccess = finishTime <= selected.deadline;

        return jobMapApp.get(selected.id);
    }


    /**
     * Heart of the scheduler...
     *
     * @param node node on which resources are available to be allocated
     */
    private void assignContainers(FiCaSchedulerNode node) {
        LOG.debug("assignContainers:" +
                " node=" + node.getRMNode().getNodeAddress() +
                " #applications=" + applications.size());

        // note down apllications that have be allocated
        Set<ApplicationId> appIds = new HashSet<>();

        // Try to assign containers to applications in fifo order
        for (Map.Entry<ApplicationId, SchedulerApplication<FiCaSchedulerApp>> e : applications
                .entrySet()) {
            // I modified the container assignment strategy from a FIFO order to the CARL order.
            e = chooseAppInCARLOrder(appIds);

            FiCaSchedulerApp application = e.getValue().getCurrentAppAttempt();
            if (application == null) {
                continue;
            }

            LOG.debug("pre-assignContainers");
            application.showRequests();
            synchronized (application) {
                // Check if this resource is on the blacklist
                if (SchedulerAppUtils.isBlacklisted(application, node, LOG)) {
                    continue;
                }

                for (Priority priority : application.getPriorities()) {
                    int maxContainers =
                            getMaxAllocatableContainers(application, priority, node,
                                    NodeType.OFF_SWITCH);
                    // Ensure the application needs containers of this priority
                    if (maxContainers > 0) {
                        int assignedContainers =
                                assignContainersToApp(node, application, priority);
                        // Do not assign out of order w.r.t priorities
                        if (assignedContainers == 0) {
                            break;
                        }
                    }
                }
            }

            LOG.debug("post-assignContainers");
            application.showRequests();

            // Done
            if (Resources.lessThan(resourceCalculator, clusterResource,
                    node.getAvailableResource(), minimumAllocation)) {
                break;
            }
        }

        // Update the applications' headroom to correctly take into
        // account the containers assigned in this update.
        for (SchedulerApplication<FiCaSchedulerApp> application : applications.values()) {
            FiCaSchedulerApp attempt =
                    (FiCaSchedulerApp) application.getCurrentAppAttempt();
            if (attempt == null) {
                continue;
            }
            updateAppHeadRoom(attempt);
        }
    }

    private int assignContainersToApp(FiCaSchedulerNode node, FiCaSchedulerApp application, Priority priority) {

        ApplicationId appId = application.getApplicationId();
        ApplicationInformation appInfo = applicationLocalInfo.get(appId);

        if (appInfo == null) {
            LOG.warn("ApplicationInformation not found for ApplicationId: " + appId);
            return 0;
        }


        for (Map.Entry<NodeId, FiCaSchedulerNode> e : nodes.entrySet()) {
            nameToNode.put(e.getValue().getNodeName(), e.getKey());
        }

        ResourceRequest request = application.getResourceRequest(priority, "*");
        if (request.getNumContainers() == 0) {
            return 0;
        }
        Resource capability = request.getCapability();

        // Get realAssign and splitLocal from ApplicationInformation
        Map<String, Integer> realAssign = appInfo.getRealAssign();
        Map<String, Integer> splitLocal = appInfo.getSplitLocal();

        // Sort realAssign by value (assigned map tasks) from high to low
        List<Map.Entry<String, Integer>> sortedRealAssign = new ArrayList<>(realAssign.entrySet());
        Collections.sort(sortedRealAssign, new Comparator<Map.Entry<String, Integer>>() {
            @Override
            public int compare(Map.Entry<String, Integer> e1, Map.Entry<String, Integer> e2) {
                return Integer.compare(e2.getValue(), e1.getValue());  // Descending order
            }
        });

        // Step 1: Try to allocate based on realAssign (servers with already assigned tasks)
        for (Map.Entry<String, Integer> entry : sortedRealAssign) {
            String nodeName = entry.getKey();
            FiCaSchedulerNode fiCaSchedulerNode = nodes.get(nameToNode.get(nodeName));
            if (fiCaSchedulerNode.getAvailableResource().getMemory() / capability.getMemory() < 1)
                continue;
            if (entry.getValue() > 0) {
                // Assign the map task to this node
                int assignedContainers =
                        assignContainersOnNode(fiCaSchedulerNode, application, priority);
                appInfo.setRealAssign(nodeName, assignedContainers);
                LOG.info("Assigned map task to node: " + nodeName);
                return assignedContainers; // Successfully assigned one container
            }
        }

        // Step 2: If no server from realAssign has available resources, fallback to splitLocal
        List<Map.Entry<String, Integer>> sortedSplitLocal = new ArrayList<>(splitLocal.entrySet());
        Collections.sort(sortedSplitLocal, new Comparator<Map.Entry<String, Integer>>() {
            @Override
            public int compare(Map.Entry<String, Integer> e1, Map.Entry<String, Integer> e2) {
                return Integer.compare(e2.getValue(), e1.getValue());  // Descending order
            }
        });

        for (Map.Entry<String, Integer> entry : sortedSplitLocal) {
            String nodeName = entry.getKey();
            FiCaSchedulerNode fiCaSchedulerNode = nodes.get(nameToNode.get(nodeName));
            if (fiCaSchedulerNode.getAvailableResource().getMemory() / capability.getMemory() < 1)
                continue;
            int assignedContainers =
                    assignContainersOnNode(fiCaSchedulerNode, application, priority);
            appInfo.setRealAssign(nodeName, assignedContainers);
            LOG.info("Assigned map task to node: " + nodeName);
            return assignedContainers; // Successfully assigned one container
        }

        // If no resources are available, return 0
        LOG.warn("No available resources for map task assignment.");
        return 0;
    }


    private int getMaxAllocatableContainers(FiCaSchedulerApp application,
                                            Priority priority, FiCaSchedulerNode node, NodeType type) {
        int maxContainers = 0;

        ResourceRequest offSwitchRequest =
                application.getResourceRequest(priority, ResourceRequest.ANY);
        if (offSwitchRequest != null) {
            maxContainers = offSwitchRequest.getNumContainers();
        }

        if (type == NodeType.OFF_SWITCH) {
            return maxContainers;
        }

        if (type == NodeType.RACK_LOCAL) {
            ResourceRequest rackLocalRequest =
                    application.getResourceRequest(priority, node.getRMNode().getRackName());
            if (rackLocalRequest == null) {
                return maxContainers;
            }

            maxContainers = Math.min(maxContainers, rackLocalRequest.getNumContainers());
        }

        if (type == NodeType.NODE_LOCAL) {
            ResourceRequest nodeLocalRequest =
                    application.getResourceRequest(priority, node.getRMNode().getNodeAddress());
            if (nodeLocalRequest != null) {
                maxContainers = Math.min(maxContainers, nodeLocalRequest.getNumContainers());
            }
        }

        return maxContainers;
    }


    private int assignContainersOnNode(FiCaSchedulerNode node,
                                       FiCaSchedulerApp application, Priority priority
    ) {
        // Data-local
        int nodeLocalContainers =
                assignNodeLocalContainers(node, application, priority);

        // Rack-local
        int rackLocalContainers =
                assignRackLocalContainers(node, application, priority);

        // Off-switch
        int offSwitchContainers =
                assignOffSwitchContainers(node, application, priority);


        LOG.debug("assignContainersOnNode:" +
                " node=" + node.getRMNode().getNodeAddress() +
                " application=" + application.getApplicationId().getId() +
                " priority=" + priority.getPriority() +
                " #assigned=" +
                (nodeLocalContainers + rackLocalContainers + offSwitchContainers));


        return (nodeLocalContainers + rackLocalContainers + offSwitchContainers);
    }

    private int assignNodeLocalContainers(FiCaSchedulerNode node,
                                          FiCaSchedulerApp application, Priority priority) {
        int assignedContainers = 0;
        ResourceRequest request =
                application.getResourceRequest(priority, node.getNodeName());
        if (request != null) {
            // Don't allocate on this node if we don't need containers on this rack
            ResourceRequest rackRequest =
                    application.getResourceRequest(priority,
                            node.getRMNode().getRackName());
            if (rackRequest == null || rackRequest.getNumContainers() <= 0) {
                return 0;
            }

            int assignableContainers =
                    Math.min(
                            getMaxAllocatableContainers(application, priority, node,
                                    NodeType.NODE_LOCAL),
                            request.getNumContainers());
            assignedContainers =
                    assignContainer(node, application, priority,
                            assignableContainers, request, NodeType.NODE_LOCAL);
        }
        return assignedContainers;
    }

    private int assignRackLocalContainers(FiCaSchedulerNode node,
                                          FiCaSchedulerApp application, Priority priority) {
        int assignedContainers = 0;
        ResourceRequest request =
                application.getResourceRequest(priority, node.getRMNode().getRackName());
        if (request != null) {
            // Don't allocate on this rack if the application doens't need containers
            ResourceRequest offSwitchRequest =
                    application.getResourceRequest(priority, ResourceRequest.ANY);
            if (offSwitchRequest.getNumContainers() <= 0) {
                return 0;
            }

            int assignableContainers =
                    Math.min(
                            getMaxAllocatableContainers(application, priority, node,
                                    NodeType.RACK_LOCAL),
                            request.getNumContainers());
            assignedContainers =
                    assignContainer(node, application, priority,
                            assignableContainers, request, NodeType.RACK_LOCAL);
        }
        return assignedContainers;
    }

    private int assignOffSwitchContainers(FiCaSchedulerNode node,
                                          FiCaSchedulerApp application, Priority priority) {
        int assignedContainers = 0;
        ResourceRequest request =
                application.getResourceRequest(priority, ResourceRequest.ANY);
        if (request != null) {
            assignedContainers =
                    assignContainer(node, application, priority,
                            request.getNumContainers(), request, NodeType.OFF_SWITCH);
        }
        return assignedContainers;
    }

    private int assignContainer(FiCaSchedulerNode node, FiCaSchedulerApp application,
                                Priority priority, int assignableContainers,
                                ResourceRequest request, NodeType type) {
        LOG.debug("assignContainers:" +
                " node=" + node.getRMNode().getNodeAddress() +
                " application=" + application.getApplicationId().getId() +
                " priority=" + priority.getPriority() +
                " assignableContainers=" + assignableContainers +
                " request=" + request + " type=" + type);
        Resource capability = request.getCapability();

        int availableContainers =
                node.getAvailableResource().getMemory() / capability.getMemory(); // TODO: A buggy
        // application
        // with this
        // zero would
        // crash the
        // scheduler.
        int assignedContainers =
                Math.min(assignableContainers, availableContainers);

        if (assignedContainers > 0) {
            for (int i=0; i < assignedContainers; ++i) {

                NodeId nodeId = node.getRMNode().getNodeID();
                ContainerId containerId = BuilderUtils.newContainerId(application
                        .getApplicationAttemptId(), application.getNewContainerId());

                // Create the container
                Container container =
                        BuilderUtils.newContainer(containerId, nodeId, node.getRMNode()
                                .getHttpAddress(), capability, priority, null);

                // Allocate!

                // Inform the application
                RMContainer rmContainer =
                        application.allocate(type, node, priority, request, container);

                // Inform the node
                node.allocateContainer(rmContainer);

                // Update usage for this container
                increaseUsedResources(rmContainer);
            }

        }

        return assignedContainers;
    }

    private synchronized void nodeUpdate(RMNode rmNode) {
        FiCaSchedulerNode node = getNode(rmNode.getNodeID());

        List<UpdatedContainerInfo> containerInfoList = rmNode.pullContainerUpdates();
        List<ContainerStatus> newlyLaunchedContainers = new ArrayList<ContainerStatus>();
        List<ContainerStatus> completedContainers = new ArrayList<ContainerStatus>();
        for(UpdatedContainerInfo containerInfo : containerInfoList) {
            newlyLaunchedContainers.addAll(containerInfo.getNewlyLaunchedContainers());
            completedContainers.addAll(containerInfo.getCompletedContainers());
        }
        // Processing the newly launched containers
        for (ContainerStatus launchedContainer : newlyLaunchedContainers) {
            containerLaunchedOnNode(launchedContainer.getContainerId(), node);
        }
        // Process completed containers
        for (ContainerStatus completedContainer : completedContainers) {
            ContainerId containerId = completedContainer.getContainerId();
            LOG.debug("Container FINISHED: " + containerId);
            completedContainer(getRMContainer(containerId),
                    completedContainer, RMContainerEventType.FINISHED);
        }

        if (rmContext.isWorkPreservingRecoveryEnabled()
                && !rmContext.isSchedulerReadyForAllocatingContainers()) {
            return;
        }

        if (Resources.greaterThanOrEqual(resourceCalculator, clusterResource,
                node.getAvailableResource(),minimumAllocation)) {
            LOG.debug("Node heartbeat " + rmNode.getNodeID() +
                    " available resource = " + node.getAvailableResource());

            assignContainers(node);

            LOG.debug("Node after allocation " + rmNode.getNodeID() + " resource = "
                    + node.getAvailableResource());
        }

        updateAvailableResourcesMetrics();
    }

    private void increaseUsedResources(RMContainer rmContainer) {
        Resources.addTo(usedResource, rmContainer.getAllocatedResource());
    }

    private void updateAppHeadRoom(SchedulerApplicationAttempt schedulerAttempt) {
        schedulerAttempt.setHeadroom(Resources.subtract(clusterResource,
                usedResource));
    }

    private void updateAvailableResourcesMetrics() {
        metrics.setAvailableResourcesToQueue(Resources.subtract(clusterResource,
                usedResource));
    }

    @Override
    public void handle(SchedulerEvent event) {
        switch(event.getType()) {
            case NODE_ADDED:
            {
                NodeAddedSchedulerEvent nodeAddedEvent = (NodeAddedSchedulerEvent)event;
                addNode(nodeAddedEvent.getAddedRMNode());
                recoverContainersOnNode(nodeAddedEvent.getContainerReports(),
                        nodeAddedEvent.getAddedRMNode());

            }
            break;
            case NODE_REMOVED:
            {
                NodeRemovedSchedulerEvent nodeRemovedEvent = (NodeRemovedSchedulerEvent)event;
                removeNode(nodeRemovedEvent.getRemovedRMNode());
            }
            break;
            case NODE_RESOURCE_UPDATE:
            {
                NodeResourceUpdateSchedulerEvent nodeResourceUpdatedEvent =
                        (NodeResourceUpdateSchedulerEvent)event;
                updateNodeResource(nodeResourceUpdatedEvent.getRMNode(),
                        nodeResourceUpdatedEvent.getResourceOption());
            }
            break;
            case NODE_UPDATE:
            {
                NodeUpdateSchedulerEvent nodeUpdatedEvent =
                        (NodeUpdateSchedulerEvent)event;
                nodeUpdate(nodeUpdatedEvent.getRMNode());
            }
            break;
            case APP_ADDED:
            {
                AppAddedSchedulerEvent appAddedEvent = (AppAddedSchedulerEvent) event;
                addApplication(appAddedEvent.getApplicationId(),
                        appAddedEvent.getQueue(), appAddedEvent.getUser(),
                        appAddedEvent.getIsAppRecovering());
            }
            break;
            case APP_REMOVED:
            {
                AppRemovedSchedulerEvent appRemovedEvent = (AppRemovedSchedulerEvent)event;
                doneApplication(appRemovedEvent.getApplicationID(),
                        appRemovedEvent.getFinalState());
            }
            break;
            case APP_ATTEMPT_ADDED:
            {
                AppAttemptAddedSchedulerEvent appAttemptAddedEvent =
                        (AppAttemptAddedSchedulerEvent) event;
                addApplicationAttempt(appAttemptAddedEvent.getApplicationAttemptId(),
                        appAttemptAddedEvent.getTransferStateFromPreviousAttempt(),
                        appAttemptAddedEvent.getIsAttemptRecovering());
            }
            break;
            case APP_ATTEMPT_REMOVED:
            {
                AppAttemptRemovedSchedulerEvent appAttemptRemovedEvent =
                        (AppAttemptRemovedSchedulerEvent) event;
                try {
                    doneApplicationAttempt(
                            appAttemptRemovedEvent.getApplicationAttemptID(),
                            appAttemptRemovedEvent.getFinalAttemptState(),
                            appAttemptRemovedEvent.getKeepContainersAcrossAppAttempts());
                } catch(IOException ie) {
                    LOG.error("Unable to remove application "
                            + appAttemptRemovedEvent.getApplicationAttemptID(), ie);
                }
            }
            break;
            case CONTAINER_EXPIRED:
            {
                ContainerExpiredSchedulerEvent containerExpiredEvent =
                        (ContainerExpiredSchedulerEvent) event;
                ContainerId containerid = containerExpiredEvent.getContainerId();
                completedContainer(getRMContainer(containerid),
                        SchedulerUtils.createAbnormalContainerStatus(
                                containerid,
                                SchedulerUtils.EXPIRED_CONTAINER),
                        RMContainerEventType.EXPIRE);
            }
            break;
            case CONTAINER_RESCHEDULED:
            {
                ContainerRescheduledEvent containerRescheduledEvent =
                        (ContainerRescheduledEvent) event;
                RMContainer container = containerRescheduledEvent.getContainer();
                recoverResourceRequestForContainer(container);
            }
            break;
            default:
                LOG.error("Invalid eventtype " + event.getType() + ". Ignoring!");
        }
    }


    @Lock(CARLScheduler.class)
    @Override
    protected synchronized void completedContainer(RMContainer rmContainer,
                                                   ContainerStatus containerStatus, RMContainerEventType event) {
        if (rmContainer == null) {
            LOG.info("Null container completed...");
            return;
        }

        // Get the application for the finished container
        Container container = rmContainer.getContainer();
        FiCaSchedulerApp application =
                getCurrentAttemptForContainer(container.getId());
        ApplicationId appId =
                container.getId().getApplicationAttemptId().getApplicationId();

        // Get the node on which the container was allocated
        FiCaSchedulerNode node = getNode(container.getNodeId());

        if (application == null) {
            LOG.info("Unknown application: " + appId +
                    " released container " + container.getId() +
                    " on node: " + node +
                    " with event: " + event);
            return;
        }

        // Inform the application
        application.containerCompleted(rmContainer, containerStatus, event);

        // added by nana
        List<String> containerInfo = new ArrayList<>();
        containerInfo.add(String.valueOf(rmContainer.getContainer().getPriority().getPriority()));
        containerInfo.add(String.valueOf(rmContainer.getCreationTime()));
        containerInfo.add(String.valueOf(rmContainer.getFinishTime()));
        containerInfo.add(rmContainer.getAllocatedNode().toString());
        containerInfo.add(String.valueOf(rmContainer.getContainerExitStatus()));
        containerInfo.add(String.valueOf(rmContainer.getContainerState()));
        containerInfo.add(String.valueOf(rmContainer.getState()));
        printInJSONMap.get(appId).containersInfo.put(rmContainer.getContainerId().toString(),
                containerInfo);

        // Inform the node
        node.releaseContainer(container);

        // Update total usage
        Resources.subtractFrom(usedResource, container.getResource());

        LOG.info("Application attempt " + application.getApplicationAttemptId() +
                " released container " + container.getId() +
                " on node: " + node +
                " with event: " + event);

    }

    private Resource usedResource = recordFactory.newRecordInstance(Resource.class);

    private synchronized void removeNode(RMNode nodeInfo) {
        FiCaSchedulerNode node = getNode(nodeInfo.getNodeID());
        if (node == null) {
            return;
        }
        // Kill running containers
        for(RMContainer container : node.getRunningContainers()) {
            completedContainer(container,
                    SchedulerUtils.createAbnormalContainerStatus(
                            container.getContainerId(),
                            SchedulerUtils.LOST_CONTAINER),
                    RMContainerEventType.KILL);
        }

        //Remove the node
        this.nodes.remove(nodeInfo.getNodeID());
        updateMaximumAllocation(node, false);

        // Update cluster metrics
        Resources.subtractFrom(clusterResource, node.getTotalResource());
    }

    @Override
    public QueueInfo getQueueInfo(String queueName,
                                  boolean includeChildQueues, boolean recursive) {
        return DEFAULT_QUEUE.getQueueInfo(false, false);
    }

    @Override
    public List<QueueUserACLInfo> getQueueUserAclInfo() {
        return DEFAULT_QUEUE.getQueueUserAclInfo(null);
    }

    @Override
    public ResourceCalculator getResourceCalculator() {
        return resourceCalculator;
    }

    private synchronized void addNode(RMNode nodeManager) {
        FiCaSchedulerNode schedulerNode = new FiCaSchedulerNode(nodeManager,
                usePortForNodeName);
        this.nodes.put(nodeManager.getNodeID(), schedulerNode);
        Resources.addTo(clusterResource, schedulerNode.getTotalResource());
        updateMaximumAllocation(schedulerNode, true);
    }

    @Override
    public void recover(RMState state) {
        // NOT IMPLEMENTED
    }

    @Override
    public RMContainer getRMContainer(ContainerId containerId) {
        FiCaSchedulerApp attempt = getCurrentAttemptForContainer(containerId);
        return (attempt == null) ? null : attempt.getRMContainer(containerId);
    }

    @Override
    public QueueMetrics getRootQueueMetrics() {
        return DEFAULT_QUEUE.getMetrics();
    }

    @Override
    public synchronized boolean checkAccess(UserGroupInformation callerUGI,
                                            QueueACL acl, String queueName) {
        return DEFAULT_QUEUE.hasAccess(acl, callerUGI);
    }

    @Override
    public synchronized List<ApplicationAttemptId>
    getAppsInQueue(String queueName) {
        if (queueName.equals(DEFAULT_QUEUE.getQueueName())) {
            List<ApplicationAttemptId> attempts =
                    new ArrayList<ApplicationAttemptId>(applications.size());
            for (SchedulerApplication<FiCaSchedulerApp> app : applications.values()) {
                attempts.add(app.getCurrentAppAttempt().getApplicationAttemptId());
            }
            return attempts;
        } else {
            return null;
        }
    }

    public Resource getUsedResource() {
        return usedResource;
    }
}
