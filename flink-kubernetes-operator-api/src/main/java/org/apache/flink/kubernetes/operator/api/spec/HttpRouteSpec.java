package org.apache.flink.kubernetes.operator.api.spec;

import io.fabric8.kubernetes.api.model.gatewayapi.v1.ParentReference;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.ParentReferenceBuilder;
import org.apache.flink.annotation.Experimental;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Gateway API HTTPRoute spec for exposing the Flink REST/UI endpoint. */
@Experimental
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
@JsonIgnoreProperties(ignoreUnknown = true)
public class HttpRouteSpec {

    /** Gateway API parent references. */
    private List<ParentReference> parentRefs;

    /** GatewayClass controller name */
    private String controllerName;

    /** Hostnames for the route. Supports {{name}} and {{namespace}} placeholders. */
    private List<String> hostnames;

    /** Optional path prefix. Defaults to "/". */
    private String pathPrefix;

    /** Whether to rewrite the path prefix to "/" before forwarding. */
    private Boolean rewritePrefix;

    /** Route annotations. */
    private Map<String, String> annotations;

    /** Route labels. */
    private Map<String, String> labels;

    private static List<ParentReference> toParentRefs(List<ParentReference> refs) {
        if (refs == null) {
            return List.of();
        }

        return refs.stream()
                .map(r -> new ParentReferenceBuilder()
                        .withName(r.getName())
                        .withNamespace(r.getNamespace())
                        .withSectionName(r.getSectionName())
                        .build())
                .collect(Collectors.toList());
    }
}
