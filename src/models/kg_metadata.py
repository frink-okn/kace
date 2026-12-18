from typing import Any, List, Dict, Optional, Union
import httpx
from pydantic import BaseModel, Field, PrivateAttr, field_validator, model_validator, ConfigDict
import yaml
import aiohttp
from config import config
from functools import reduce

# Define a model for the nested "contact" information
class Contact(BaseModel):
    email: Optional[List[str]] = Field(default_factory=list)
    github: Optional[List[str]] = Field(default_factory=list)
    label: Optional[str] = ""

    @field_validator("email", "github", mode="before")
    @classmethod
    def parse_comma_or_list(cls, value):
        if value is None:
            return []
        if isinstance(value, str):
            # Split on commas and strip spaces
            return [v.strip() for v in value.split(",") if v.strip()]
        elif isinstance(value, list):
            # Ensure all elements are strings and stripped
            return [str(v).strip() for v in value if str(v).strip()]
        return value
# One registry-configured augmentation step (additive-only). `name` must exist
# in the catalog in temporal_app/augmentations.py; params are validated there
# at workflow start, before any jobs run.
class AugmentationStep(BaseModel):
    name: str
    params: Dict[str, Union[str, List[str]]] = Field(default_factory=dict)

# Define a model for the nested "frink-options"
class FrinkOptions(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    # Both default to None on purpose. `Optional[str]` alone does NOT make a
    # field optional in pydantic v2 -- without a default it stays REQUIRED, and
    # a registry entry carrying only some other frink-options key (wikidata
    # grew a `kgf:` block) then fails validation. KGConfig.from_git() is read
    # by every webhook, so one such entry takes down conversion AND deployment
    # for all 40+ KGs at once. Consumers already guard for a missing repo.
    documentation_path: Optional[str] = Field(alias="documentation-path", default=None)
    lakefs_repo: Optional[str] = Field(alias="lakefs-repo", default=None)
    neo4j_conversion_config_path: Optional[str] = Field(alias="neo4j-conversion-config-path", default="")
    augmentations: Optional[List[AugmentationStep]] = Field(default_factory=list)
    # `kgf build` semantics/contents, copied verbatim into the bundle config by
    # temporal_app/kgf_config.render(); kgf-rs owns the schema.
    kgf: Optional[Dict[str, Any]] = None

# Define a model for each KG item
class KG(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    description: str
    frink_options: Optional[FrinkOptions] = Field(None, alias="frink-options")
    contacts: Optional[List[Contact]] = None
    # @deprecated field contact
    contact: Optional[Contact] = None
    # Registry entries carry either one URL or a list of them.
    funding: Optional[Union[str, List[str]]] = None
    homepage: Optional[str] = None
    license: Optional[str] = None
    shortname: Optional[str] = None
    sparql: Optional[str] = None
    template: Optional[str] = None
    title: Optional[str] = None
    tpf: Optional[str] = None
    stats: Optional[str] = None

    @model_validator(mode="after")
    def migrate_contact_field(self):
        if self.contacts is None and self.contact is not None:
            self.contacts = [self.contact]
        return self

    @property
    def emails(self):
        if not self.contacts:
            return []
        return list(reduce(lambda x, y: x + y.email, self.contacts, []))

    @property
    def github_handles(self) -> List[str]:
        if not self.contacts:
            return []
        return list(reduce(lambda x, y: x + y.github, self.contacts, []))

# Define a container model for the entire YAML structure
class KGConfig(BaseModel):
    kgs: List[KG]
    _by_key: Dict[str, KG] = PrivateAttr()

    @staticmethod
    async def from_git():
        async with aiohttp.ClientSession() as session:
            response = await session.get(config.kg_config_url)
            kgs = yaml.safe_load(await response.text())
            return KGConfig(**kgs)

    @staticmethod
    def from_git_sync():
        with httpx.Client() as session:
            response  = session.get(config.kg_config_url)
            kgs = yaml.safe_load(response.text)
            return KGConfig(**kgs)


    def __init__(self, **data):
        super().__init__(**data)
        # Build the lookup dictionary only for items with a lakefs_repo
        self._by_key = {
            kg.frink_options.lakefs_repo: kg
            for kg in self.kgs
            if kg.frink_options and kg.frink_options.lakefs_repo
        }

    def get_by_repo(self, repo_id: str) -> Optional[KG]:
        kg = self._by_key.get(repo_id)
        if kg is None and repo_id in config.conversion_skip_repos:
            kg = KG(
                description=f"Synthetic entry for {repo_id} (no registry record; CONVERSION_SKIP_REPOS)",
                shortname=repo_id,
                title=repo_id,
                frink_options=FrinkOptions(
                    **{"documentation-path": "", "lakefs-repo": repo_id, "neo4j-conversion-config-path": ""}
                ),
                contacts=[],
            )
        return kg

# Example usage:
if __name__ == "__main__":
    # Your YAML content as a string
    import asyncio

    # Create the KGConfig instance from the dict
    config = asyncio.run(KGConfig.from_git())
    # user_names = set()
    # for kg in config.kgs:
    #     for c in kg.contacts:
    #         if c.github:
    #             for g in c.github:
    #                 user_names.add(g)
    #
    # for u in user_names:
    #     print(u)


    # # Now you can lookup KG items by their lakefs_repo value
    # repos = ['securechainkg',
    #     'geoconnex',
    #     'spatialkg',
    #     'hydrologykg',
    #     'dreamkg',
    #     'scales',
    #     'spoke-genelab',
    #     'spoke-okn',
    #     'biobricks-aopwiki',
    #     'biobricks-mesh'
    # ]
    # text = ""
    # for r in repos:
    #     for c in config.kgs:
    #         if c.shortname == r:
    #             options = c.frink_options
    #             if options:
    #                 text += " " + options.lakefs_repo
    #
    # print(text)
    # print(config.get_by_repo("gene-expression-atlas-okn"))
    bioheath = config.get_by_repo("evoweb")
    print(config.get_by_repo("evoweb").frink_options)
    print(bioheath.emails)
    # print(config.get_by_repo("dream-kg").contact.emil)

