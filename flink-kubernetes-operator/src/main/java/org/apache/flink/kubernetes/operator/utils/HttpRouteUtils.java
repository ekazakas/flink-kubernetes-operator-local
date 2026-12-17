package org.apache.flink.kubernetes.operator.utils;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.kubernetes.operator.api.FlinkBlueGreenDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.spec.HttpRouteSpec;
import org.apache.flink.kubernetes.operator.controller.bluegreen.BlueGreenContext;
import io.fabric8.kubernetes.api.model.gateway.v1.HTTPRoute;
import io.fabric8.kubernetes.api.model.gateway.v1.HTTPRouteBuilder;
import io.fabric8.kubernetes.api.model.gateway.v1.HTTPRouteRuleBuilder;
import io.fabric8.kubernetes.api.model.gateway.v1.ParentReference;
import io.fabric8.kubernetes.api.model.gateway.v1.ParentReferenceBuilder;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.javaoperatorsdk.operator.api.reconciler.Context;

import java.util.logging.Logger;

import static org.apache.flink.kubernetes.operator.utils.EventSourceUtils.LABEL_COMPONENT_HTTPROUTE;

public class HttpRouteUtils {

    private static final Logger LOG = LoggerFactory.getLogger(HttpRouteUtils.class);
    public static final String HTTPROUTE_MANAGEMENT = "HttpRouteManagement";
    private static final String REST_SVC_NAME_SUFFIX = "-rest";
    private static final String ROOT = "/";

    public static void reconcileHttpRoute(
            FlinkResourceContext<?> ctx,
            FlinkDeploymentSpec spec,
            Configuration conf,
            KubernetesClient client,
            EventRecorder eventRecorder) {
        if (!ctx.getOperatorConfig().isManageHttpRoute()) {
            if (spec.getHttpRoute() != null) {
                eventRecorder.triggerEvent(
                        ctx.getResource(),
                        EventRecorder.Type.Warning,
                        HTTPROUTE_MANAGEMENT,
                        "HTTPRoute management is turned off but httpRoute set in spec",
                        EventRecorder.Component.Operator,
                        client);
            }
            return;
        }
        var owner = ctx.getResource();
        reconcile(
                owner,
                spec.getHttpRoute(),
                conf,
                client,
                ctx.getJosdkContext(),
                owner.getMetadata().getName() + REST_SVC_NAME_SUFFIX);
    }

    public static void reconcileBlueGreenHttpRoute(
            BlueGreenContext context,
            boolean manage,
            FlinkDeployment active,
            Configuration conf,
            Context<FlinkBlueGreenDeployment> josdk) {
        if (!manage) {
            return;
        }
        var bg = context.getBgDeployment();
        reconcile(
                bg,
                bg.getSpec().getHttpRoute(),
                conf,
                josdk.getClient(),
                josdk,
                active.getMetadata().getName() + REST_SVC_NAME_SUFFIX);
    }

    private static void reconcile(
            HasMetadata owner,
            HttpRouteSpec spec,
            Configuration conf,
            KubernetesClient client,
            Context<?> josdk,
            String svc) {
        if (spec == null) {
            josdk.getSecondaryResource(HTTPRoute.class).ifPresent(r -> client.resource(r).delete());
            return;
        }
        HTTPRoute route = buildHttpRoute(owner, spec, svc, conf.get(RestOptions.PORT));
        IngressUtils.setOwnerReference(owner, List.of(route)); // make package-private
        LOG.info("Updating HTTPRoute {}", route.getMetadata().getName());
        client.resource(route)
                .inNamespace(owner.getMetadata().getNamespace())
                .createOr(NonDeletingOperation::update);
    }

    static HTTPRoute buildHttpRoute(HasMetadata owner, HttpRouteSpec spec, String svc, int port) {
        var meta = owner.getMetadata();
        String path =
                Optional.ofNullable(spec.getPathPrefix())
                        .filter(StringUtils::isNotBlank)
                        .map(p -> substitute(p, meta.getName(), meta.getNamespace()))
                        .orElse(ROOT);
        boolean rewrite = !ROOT.equals(path) && !Boolean.FALSE.equals(spec.getRewritePrefix());

        Map<String, String> labels =
                new HashMap<>(Optional.ofNullable(spec.getLabels()).orElse(Map.of()));
        labels.put(Constants.LABEL_COMPONENT_KEY, LABEL_COMPONENT_HTTPROUTE);

        var rule =
                new HTTPRouteRuleBuilder()
                        .addNewMatch()
                        .withNewPath()
                        .withType("PathPrefix")
                        .withValue(path)
                        .endPath()
                        .endMatch()
                        .addNewBackendRef()
                        .withName(svc)
                        .withPort(port)
                        .endBackendRef();
        if (rewrite) {
            rule.addNewFilter()
                    .withType("URLRewrite")
                    .withNewUrlRewrite()
                    .withNewPath()
                    .withType("ReplacePrefixMatch")
                    .withReplacePrefixMatch(ROOT)
                    .endPath()
                    .endUrlRewrite()
                    .endFilter();
        }

        List<String> hostnames =
                Optional.ofNullable(spec.getHostnames()).orElse(List.of()).stream()
                        .map(h -> substitute(h, meta.getName(), meta.getNamespace()))
                        .collect(Collectors.toList());

        return new HTTPRouteBuilder()
                .withNewMetadata()
                .withName(meta.getName())
                .withNamespace(meta.getNamespace())
                .withLabels(labels)
                .withAnnotations(spec.getAnnotations())
                .endMetadata()
                .withNewSpec()
                .withParentRefs(toParentRefs(spec.getParentRefs()))
                .withHostnames(hostnames)
                .withRules(rule.build())
                .endSpec()
                .build();
    }

    private static List<ParentReference> toParentRefs(
            List<HttpRouteSpec.GatewayParentReference> refs) {
        return refs.stream()
                .map(
                        r ->
                                new ParentReferenceBuilder()
                                        .withName(r.getName())
                                        .withNamespace(r.getNamespace())
                                        .withSectionName(r.getSectionName())
                                        .build())
                .collect(Collectors.toList());
    }

    static String substitute(String s, String name, String namespace) {
        /* reuse IngressUtils NAME_PTN/NAMESPACE_PTN */
    }

    public static boolean isGatewayApiAvailable(KubernetesClient client) {
        return client.supports(HTTPRoute.class);
    }
}
