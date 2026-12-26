package io.cacheserver.core.state;
import static org.junit.jupiter.api.Assertions.*;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;
class StateRecordTest {
 @Test void rejectsNegativeVersion() {
  var now = Instant.parse("2026-01-01T00:00:00Z");
  assertThrows(IllegalArgumentException.class, () -> new StateRecord("s1","tenant-a",StateCategory.SESSION,-1,now,null,Map.of()));
 }
 @Test void defensivelyCopiesAttributes() {
  var attrs = new java.util.HashMap<String,String>(); attrs.put("region","eu");
  var record = new StateRecord("s1","tenant-a",StateCategory.SESSION,0,Instant.parse("2026-01-01T00:00:00Z"),null,attrs);
  attrs.put("region","us"); assertEquals("eu",record.attributes().get("region"));
 }
}
