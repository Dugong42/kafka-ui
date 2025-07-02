package io.kafbat.ui.model.rbac;

import io.kafbat.ui.model.rbac.AccessContext.Resource;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

@Getter
@Setter
@ToString
public abstract class ResourceSelector {

  ResourceType resourceType;

  @Nullable
  String value;
  @Nullable
  transient Pattern compiledValuePattern;

  @Nullable
  PermissionParent parent;

  public void setResource(String resourceType) {
    this.resourceType = ResourceType.fromString(resourceType.toUpperCase());
  }

  public String getResource() {
    return this.resourceType.toString();
  }
  
  public boolean matches(Resource resource) {
    return resource != null
        && this.matchesResource(resource)
        && this.matchesParents(resource);
  }

  private boolean matchesResource(Resource resource) {
    return this.matchesResourceType(resource.resourceType())
        && this.matchesValue(resource.name());
  }

  private boolean matchesValue(String resourceName) {
    return compiledValuePattern == null
        || compiledValuePattern != null && compiledValuePattern.matcher(resourceName).matches();
  }

  private boolean matchesResourceType(ResourceType type) {
    return this.resourceType == type;
  }

  private boolean matchesParents(Resource resource) {
    return parent == null
        || parent != null && parent.matches(resource.parent());
  }

  public abstract void validate();
  public abstract void transform();

}
