use crate::messages::worker::FooterCheckRequest;

pub(crate) const THREAD_NAME_PREFIX: &str = "solBlkVerFoot";

pub(crate) fn check_footer(FooterCheckRequest { footer_check }: FooterCheckRequest) -> bool {
    footer_check.run()
}
