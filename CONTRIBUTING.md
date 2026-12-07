# Contributing

We welcome contributions to this project. This document explains how they are handled.

## Before you begin

### Sign the Contributor License Agreement

Contributions must be accompanied by a
[Contributor License Agreement](https://cla.developers.google.com/about) (CLA). You (or your
employer) retain the copyright to your contribution; the CLA gives us permission to use and
redistribute it as part of the project. If you or your employer have already signed the Google CLA
for another project, you probably don't need to sign it again. Visit
<https://cla.developers.google.com/> to see your current agreements or to sign a new one.

### Review the community guidelines

This project follows
[Google's Open Source Community Guidelines](https://opensource.google/conduct/).

## Contribution process

The steps below apply to every pull request, including small fixes.

1.  For larger changes, open an issue first to discuss the approach with the maintainers.
2.  Open a pull request against `main`. Fill in the pull request template, including its tags:
    `RELEASE_NOTES=` with the user-facing change (or `NONE`), and how the change was tested
    (`AUTOMATICALLY_TESTED=`, `MANUALLY_TESTED=` or `NOT_TESTED=`).
3.  Automated checks verify the CLA and that the pull request can be accepted. Some files are
    maintained by the project team and cannot be changed through pull requests, and new top-level
    directories and new packages directly under `pkg/` are created by the project team; the checks
    report both.
4.  A maintainer looks at the pull request and, once it is ready, imports it into Google's code
    review and testing tools, where it is reviewed and tested. Review feedback is shared on the
    pull request.
5.  Address the feedback by pushing new commits to the same pull request. Each update is checked by
    a maintainer before it is imported and tested again.
6.  Once the change is approved, a maintainer submits it. It then appears on `main` and the pull
    request is marked as merged automatically. Pull requests are never merged through GitHub
    directly.
