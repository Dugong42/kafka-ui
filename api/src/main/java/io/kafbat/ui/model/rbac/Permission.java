package io.kafbat.ui.model.rbac;

import static org.apache.commons.collections.CollectionUtils.isNotEmpty;

import com.google.common.base.Preconditions;
import io.kafbat.ui.model.ActionDTO;
import io.kafbat.ui.model.rbac.permission.PermissibleAction;
import java.util.List;
import java.util.regex.Pattern;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

@Getter
@Setter
@ToString(callSuper = true)
@EqualsAndHashCode(callSuper = true)
public class Permission extends ResourceSelector {

  List<String> actions;
  transient List<PermissibleAction> parsedActions; // includes all dependant actions

  public void setResource(String resourceType) {
    this.resourceType = ResourceType.fromString(resourceType.toUpperCase());
  }

  public String getResource() {
    return this.resourceType.toString();
  }

  @Override
  public void validate() {
    Preconditions.checkNotNull(resourceType, "resource cannot be null");
    Preconditions.checkArgument(isNotEmpty(actions), "Actions list for %s can't be null or empty", resourceType);

    if (parent != null) {
      parent.validate();
    }
  }

  @Override
  public void transform() {
    if (value != null) {
      compiledValuePattern = Pattern.compile(value);
    }
    
    if (parent != null) {
      parent.transform();
    }

    if (actions.stream().anyMatch(ActionDTO.ALL.name()::equalsIgnoreCase)) {
      parsedActions = resourceType.allActions();
    } else {
      parsedActions = resourceType.parseActionsWithDependantsUnnest(actions);
    }
  }

}
