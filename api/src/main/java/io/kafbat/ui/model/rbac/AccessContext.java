package io.kafbat.ui.model.rbac;

import static io.kafbat.ui.model.rbac.permission.SchemaAction.MODIFY_GLOBAL_COMPATIBILITY;

import com.google.common.base.Preconditions;
import io.kafbat.ui.model.rbac.permission.AclAction;
import io.kafbat.ui.model.rbac.permission.ApplicationConfigAction;
import io.kafbat.ui.model.rbac.permission.AuditAction;
import io.kafbat.ui.model.rbac.permission.ClientQuotaAction;
import io.kafbat.ui.model.rbac.permission.ClusterConfigAction;
import io.kafbat.ui.model.rbac.permission.ConnectAction;
import io.kafbat.ui.model.rbac.permission.ConnectorAction;
import io.kafbat.ui.model.rbac.permission.ConsumerGroupAction;
import io.kafbat.ui.model.rbac.permission.KsqlAction;
import io.kafbat.ui.model.rbac.permission.PermissibleAction;
import io.kafbat.ui.model.rbac.permission.SchemaAction;
import io.kafbat.ui.model.rbac.permission.TopicAction;
import jakarta.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.security.access.AccessDeniedException;

public record AccessContext(String cluster,
    List<ResourceAccess> accessedResources,
    String operationName,
    @Nullable Object operationParams) {

  public interface Resource {
    String name();

    ResourceType resourceType();

    Resource parent();

    String path();
  }

  public interface ResourceAccess extends Resource {
    // will be used for audit, should be serializable via json object mapper
    @Nullable
    Object resourceId();

    ResourceType resourceType();

    Collection<PermissibleAction> requestedActions();

    boolean isAccessible(List<Permission> userPermissions);

  }

  private static Set<PermissibleAction> allowedActions(Resource resource, List<Permission> userPermissions) {
    Set<PermissibleAction> allowedActions = userPermissions.stream()
        .filter(permission -> permission.matches(resource))
        .flatMap(p -> p.getParsedActions().stream())
        .collect(Collectors.toSet());

    // inherit permissions from ancestors
    if (resource.parent() != null) {
      allowedActions.addAll(allowedActions(resource.parent(), userPermissions));
    }
    return allowedActions;
  }

  public record ResourceParent(String name, ResourceType resourceType, Resource parent) implements Resource {

    public ResourceParent(String name, ResourceType resourceType, Resource parent) {
      this.name = name;
      this.resourceType = resourceType;
      this.parent = parent;
    }

    public ResourceParent(String name, ResourceType resourceType) {
      this(name, resourceType, null);
    }

    // TODO: maybe include the parent path in the resourceId, or simply toString the parent
    public String path() {
      String parentsRef = parent != null ? parent.path() + "." : "";
      return String.format("%s%s[%s]", parentsRef, resourceType, name);
    }

  }

  record SingleResourceAccess(@Nullable String name,
      ResourceType resourceType,
      Collection<PermissibleAction> requestedActions,
      @Nullable ResourceParent parent) implements ResourceAccess {

    SingleResourceAccess(@Nullable String name,
        ResourceType resourceType,
        Collection<PermissibleAction> requestedActions,
        @Nullable ResourceParent parent) {
      Preconditions.checkArgument(!requestedActions.isEmpty(), "actions not present");
      this.name = name;
      this.resourceType = resourceType;
      this.requestedActions = requestedActions;
      this.parent = parent;
    }

    SingleResourceAccess(ResourceType type, List<PermissibleAction> requestedActions) {
      this(null, type, requestedActions, null);
    }

    SingleResourceAccess(@Nullable String name, ResourceType type, List<PermissibleAction> requestedActions) {
      this(name, type, requestedActions, null);
    }

    @Override
    public Object resourceId() {
      return name;
    }

    @Override
    public String path() {
      return parent == null ? "" : parent.path();
    }

    @Override
    public boolean isAccessible(List<Permission> userPermissions) throws AccessDeniedException {
      return AccessContext.allowedActions(this, userPermissions).containsAll(requestedActions);
    }
  }

  public static AccessContextBuilder builder() {
    return new AccessContextBuilder();
  }

  public boolean isAccessible(List<Permission> userPermissions) {
    return accessedResources().stream()
        .allMatch(resourceAccess -> resourceAccess.isAccessible(userPermissions));
  }

  public static final class AccessContextBuilder {

    private String cluster;
    private String operationName;
    private Object operationParams;
    private final List<ResourceAccess> accessedResources = new ArrayList<>();

    private AccessContextBuilder() {
    }

    public AccessContextBuilder cluster(String cluster) {
      this.cluster = cluster;
      return this;
    }

    public AccessContextBuilder applicationConfigActions(ApplicationConfigAction... actions) {
      accessedResources.add(new SingleResourceAccess(ResourceType.APPLICATIONCONFIG, List.of(actions)));
      return this;
    }

    public AccessContextBuilder clusterConfigActions(ClusterConfigAction... actions) {
      accessedResources.add(new SingleResourceAccess(ResourceType.CLUSTERCONFIG, List.of(actions)));
      return this;
    }

    public AccessContextBuilder topicActions(String topic, TopicAction... actions) {
      accessedResources.add(new SingleResourceAccess(topic, ResourceType.TOPIC, List.of(actions)));
      return this;
    }

    public AccessContextBuilder consumerGroupActions(String consumerGroup, ConsumerGroupAction... actions) {
      accessedResources.add(new SingleResourceAccess(consumerGroup, ResourceType.CONSUMER, List.of(actions)));
      return this;
    }

    public AccessContextBuilder connectActions(String connectCluster, ConnectAction... actions) {
      accessedResources.add(new SingleResourceAccess(connectCluster, ResourceType.CONNECT, List.of(actions)));
      return this;
    }

    public AccessContextBuilder connectorActions(String connector, String connectCluster, ConnectorAction... actions) {
      accessedResources.add(new SingleResourceAccess(connector, ResourceType.CONNECTOR, List.of(actions),
          new ResourceParent(connectCluster, ResourceType.CONNECT)));
      return this;
    }

    public AccessContextBuilder schemaActions(String schema, SchemaAction... actions) {
      accessedResources.add(new SingleResourceAccess(schema, ResourceType.SCHEMA, List.of(actions)));
      return this;
    }

    public AccessContextBuilder schemaGlobalCompatChange() {
      accessedResources.add(new SingleResourceAccess(ResourceType.SCHEMA, List.of(MODIFY_GLOBAL_COMPATIBILITY)));
      return this;
    }

    public AccessContextBuilder ksqlActions(KsqlAction... actions) {
      accessedResources.add(new SingleResourceAccess(ResourceType.KSQL, List.of(actions)));
      return this;
    }

    public AccessContextBuilder aclActions(AclAction... actions) {
      accessedResources.add(new SingleResourceAccess(ResourceType.ACL, List.of(actions)));
      return this;
    }

    public AccessContextBuilder auditActions(AuditAction... actions) {
      accessedResources.add(new SingleResourceAccess(ResourceType.AUDIT, List.of(actions)));
      return this;
    }

    public AccessContextBuilder clientQuotaActions(ClientQuotaAction... actions) {
      accessedResources.add(new SingleResourceAccess(ResourceType.CLIENT_QUOTAS, List.of(actions)));
      return this;
    }

    public AccessContextBuilder operationName(String operationName) {
      this.operationName = operationName;
      return this;
    }

    public AccessContextBuilder operationParams(Object operationParams) {
      this.operationParams = operationParams;
      return this;
    }

    public AccessContextBuilder operationParams(Map<String, Object> paramsMap) {
      this.operationParams = paramsMap;
      return this;
    }

    public AccessContext build() {
      return new AccessContext(cluster, accessedResources, operationName, operationParams);
    }
  }
}
