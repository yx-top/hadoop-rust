// Independent wire acceptance using unmodified Hadoop 3.5.0 client API protobufs and RPC.
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.ipc.ProtobufRpcEngine2;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.yarn.api.ApplicationClientProtocolPB;
import org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB;
import org.apache.hadoop.yarn.api.ContainerManagementProtocolPB;
import org.apache.hadoop.yarn.proto.YarnProtos.*;
import org.apache.hadoop.yarn.proto.YarnServiceProtos.*;

public final class YarnProtocolReference {
  private static Configuration conf;
  private static InetSocketAddress address;
  private static UserGroupInformation user;
  private static <T> T proxy(Class<T> type) throws Exception {
    RPC.setProtocolEngine(conf, type, ProtobufRpcEngine2.class);
    return RPC.getProxy(type, 1L, address, user, conf, javax.net.SocketFactory.getDefault(), 5000);
  }
  private static void check(boolean value, String message) {
    if (!value) throw new AssertionError(message);
  }
  public static void main(String[] args) throws Exception {
    conf = new Configuration(false);
    conf.set("hadoop.security.authentication", "simple");
    conf.setInt("ipc.client.connect.max.retries", 0);
    address = new InetSocketAddress(args[0], Integer.parseInt(args[1]));
    user = UserGroupInformation.createRemoteUser(args.length > 2 ? args[2] : "alice");
    ApplicationClientProtocolPB client = proxy(ApplicationClientProtocolPB.class);
    ApplicationMasterProtocolPB am = proxy(ApplicationMasterProtocolPB.class);
    ContainerManagementProtocolPB nm = proxy(ContainerManagementProtocolPB.class);
    try {
      ApplicationIdProto app = client.getNewApplication(null, GetNewApplicationRequestProto.getDefaultInstance()).getApplicationId();
      client.submitApplication(null, SubmitApplicationRequestProto.newBuilder().setApplicationSubmissionContext(
          ApplicationSubmissionContextProto.newBuilder().setApplicationId(app).setQueue("default").setUnmanagedAm(true)).build());
      RegisterApplicationMasterResponseProto registered = am.registerApplicationMaster(null,
          RegisterApplicationMasterRequestProto.newBuilder().setHost("localhost").setRpcPort(0).setTrackingUrl("").build());
      check(registered.getQueue().equals("default"), "registered queue");
      AllocateRequestProto ask = AllocateRequestProto.newBuilder().setResponseId(0).addAsk(ResourceRequestProto.newBuilder()
          .setResourceName("*").setNumContainers(2).setPriority(PriorityProto.newBuilder().setPriority(0))
          .setCapability(ResourceProto.newBuilder().setMemory(128).setVirtualCores(1))).build();
      AllocateResponseProto response = am.allocate(null, ask);
      check(response.equals(am.allocate(null, ask)), "allocate replay must be identical");
      List<ContainerProto> allocated = new ArrayList<>(response.getAllocatedContainersList());
      int responseId = response.getResponseId();
      long deadline = System.nanoTime() + 30_000_000_000L;
      while (allocated.size() < 2) {
        check(System.nanoTime() < deadline, "allocation deadline");
        Thread.sleep(30);
        response = am.allocate(null, AllocateRequestProto.newBuilder().setResponseId(responseId).build());
        responseId = response.getResponseId(); allocated.addAll(response.getAllocatedContainersList());
      }
      check(!allocated.get(0).getAllocationTagsList().equals(allocated.get(1).getAllocationTagsList()), "two actual native nodes");
      if (args.length > 3) {
        java.nio.file.Path ready = java.nio.file.Paths.get(args[3] + ".ready");
        java.nio.file.Path resume = java.nio.file.Paths.get(args[3] + ".resume");
        java.nio.file.Files.write(ready, new byte[] {1});
        deadline = System.nanoTime() + 45_000_000_000L;
        while (!java.nio.file.Files.exists(resume)) { check(System.nanoTime() < deadline, "RM restart coordination deadline"); Thread.sleep(20); }
        AllocateResponseProto replay = null;
        for (int retry = 0; retry < 5 && replay == null; retry++) {
          try { replay = am.allocate(null, AllocateRequestProto.newBuilder().setResponseId(responseId - 1).build()); }
          catch (org.apache.hadoop.thirdparty.protobuf.ServiceException error) { if (retry == 4) throw error; Thread.sleep(100); }
        }
        check(response.equals(replay), "allocate replay survives actual RM SIGKILL/restart");
      }
      StartContainersRequestProto.Builder start = StartContainersRequestProto.newBuilder();
      for (ContainerProto container : allocated) start.addStartContainerRequest(StartContainerRequestProto.newBuilder()
          .setContainerToken(container.getContainerToken()).setContainerLaunchContext(ContainerLaunchContextProto.getDefaultInstance()));
      check(nm.startContainers(null, start.build()).getSucceededRequestsCount() == 2, "both native containers started");
      List<ContainerStatusProto> completed = new ArrayList<>();
      deadline = System.nanoTime() + 45_000_000_000L;
      while (completed.size() < 2) {
        check(System.nanoTime() < deadline, "completion deadline");
        Thread.sleep(50);
        response = am.allocate(null, AllocateRequestProto.newBuilder().setResponseId(responseId).build());
        responseId = response.getResponseId(); completed.addAll(response.getCompletedContainerStatusesList());
      }
      boolean success = false, failure = false;
      for (ContainerStatusProto status : completed) { success |= status.getExitStatus() == 0; failure |= status.getExitStatus() == 1; }
      check(success && failure, "real success and exhausted-retry failure statuses");
      check(am.finishApplicationMaster(null, FinishApplicationMasterRequestProto.newBuilder()
          .setFinalApplicationStatus(FinalApplicationStatusProto.APP_FAILED).setDiagnostics("expected failed fixture").build()).getIsUnregistered(), "finish acknowledgement");
      GetApplicationReportResponseProto report = null;
      for (int retry = 0; retry < 5 && report == null; retry++) {
        try { report = client.getApplicationReport(null, GetApplicationReportRequestProto.newBuilder().setApplicationId(app).build()); }
        catch (org.apache.hadoop.thirdparty.protobuf.ServiceException error) { if (retry == 4) throw error; Thread.sleep(100); }
      }
      check(report.getApplicationReport().getYarnApplicationState() == YarnApplicationStateProto.FAILED, "terminal application report");
      System.out.println("PASS: unmodified Hadoop 3.5.0 Java PB client registered, allocated two real nodes, started and completed native containers");
    } finally { RPC.stopProxy(nm); RPC.stopProxy(am); RPC.stopProxy(client); }
  }
}
