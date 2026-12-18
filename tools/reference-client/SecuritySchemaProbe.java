import org.apache.hadoop.ipc.protobuf.RpcHeaderProtos.RpcSaslProto;
import org.apache.hadoop.security.SaslRpcServer.AuthMethod;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.io.Text;
import java.util.Arrays;

/** Schema/negative capability probe only; no authenticated Java RPC is claimed. */
public final class SecuritySchemaProbe {
  public static void main(String[] args) throws Exception {
    byte[] framing = new byte[]{8,1,16,1,34,23,10,6,78,65,84,73,86,69,18,13,83,67,82,65,77,45,83,72,65,45,50,53,54};
    RpcSaslProto offer = RpcSaslProto.parseFrom(framing);
    if (offer.getState() != RpcSaslProto.SaslState.NEGOTIATE || !offer.getAuths(0).getMechanism().equals("SCRAM-SHA-256")) throw new AssertionError("SASL schema mismatch");
    boolean rejected=false;
    try { AuthMethod.valueOf(offer.getAuths(0).getMethod()); } catch (IllegalArgumentException expected) { rejected=true; }
    if (!rejected) throw new AssertionError("native method unexpectedly supported");
    Token<?> token=new Token<>(new byte[]{1,2},new byte[]{3,4},new Text("kind"),new Text("service"));
    if (!token.encodeToUrlString().equals("AgECAgMEBGtpbmQHc2VydmljZQ")) throw new AssertionError("Token envelope mismatch");
    System.out.println("{\"hadoop\":\"3.5.0\",\"sasl_protobuf_schema\":true,\"native_method_rejected\":true,\"token_url_envelope\":true,\"authenticated_java_rpc\":false,\"kerberos\":false}");
  }
}
