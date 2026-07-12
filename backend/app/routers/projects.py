import uuid
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session

from app.database import get_db
from app.deps import get_current_user
from app.security import generate_api_key
from app import models, schemas

router = APIRouter(prefix="/projects", tags=["projects"])


@router.post("", response_model=schemas.ProjectOut, status_code=201)
def create_project(payload: schemas.ProjectCreate, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    project = models.Project(organization_id=user.organization_id, name=payload.name, api_key=generate_api_key())
    db.add(project)
    db.commit()
    db.refresh(project)
    return project


@router.get("", response_model=list[schemas.ProjectOut])
def list_projects(db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    return db.query(models.Project).filter(models.Project.organization_id == user.organization_id).all()


def _get_owned_project(project_id: uuid.UUID, db: Session, user: models.User) -> models.Project:
    project = db.get(models.Project, project_id)
    if not project or project.organization_id != user.organization_id:
        raise HTTPException(404, "Project not found")
    return project


@router.get("/{project_id}", response_model=schemas.ProjectOut)
def get_project(project_id: uuid.UUID, db: Session = Depends(get_db), user: models.User = Depends(get_current_user)):
    return _get_owned_project(project_id, db, user)
